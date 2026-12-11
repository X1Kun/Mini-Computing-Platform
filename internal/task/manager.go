package task

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"github.com/google/uuid"
)

const immediateTimeout = 2 * time.Second

type Manager struct {
	store           Store
	cluster         Cluster
	namespace       string
	workers         []Worker
	durationSeconds int
	maxGPU          int

	namespaceVerification chan struct{}
	snapshotMu            sync.RWMutex
	snapshot              Snapshot
	snapshotFromWatch     bool
}

func NewManager(store Store, cluster Cluster, namespace string, workers []Worker, durationSeconds int) *Manager {
	m := &Manager{
		store: store, cluster: cluster, namespace: namespace,
		workers: workers, durationSeconds: durationSeconds,
		namespaceVerification: make(chan struct{}, 1),
		snapshot:              Snapshot{State: "unknown", Nodes: make([]NodeUsage, 0, len(workers))},
	}
	for _, worker := range workers {
		m.maxGPU = max(m.maxGPU, worker.Capacity)
		m.snapshot.Nodes = append(m.snapshot.Nodes, NodeUsage{Worker: worker})
	}
	return m
}

func (m *Manager) MaxGPU() int { return m.maxGPU }

func (m *Manager) Submit(ctx context.Context, input Submission) (Task, bool, error) {
	input, err := input.Normalize()
	if err != nil {
		return Task{}, false, err
	}
	if saved, found, err := m.store.Replay(ctx, input); found || err != nil {
		return saved, false, err
	}
	_, verificationErr := m.verifyCluster(ctx, immediateTimeout)
	gate := verificationErr
	if errors.Is(gate, errClusterUnavailable) {
		gate = nil
	}
	if verificationErr != nil {
		m.markStale()
	}

	id, err := uuid.NewRandom()
	if err != nil {
		return Task{}, false, err
	}
	taskID := id.String()
	submittedAt := time.Now().UTC()
	candidate := Task{
		ID: taskID, Name: input.Name, GPUCount: input.GPUCount, DurationSeconds: m.durationSeconds,
		Namespace: m.namespace, JobName: "task-" + taskID, SubmittedAt: submittedAt,
		Status: Queued, Phase: Submitting,
	}
	if input.GPUCount > m.maxGPU {
		candidate.Status, candidate.Phase = Failed, ""
		candidate.Reason = "GPU_REQUEST_EXCEEDS_CAPACITY"
		candidate.Message = fmt.Sprintf("Requested %d GPUs, but the maximum single-node capacity is %d.", input.GPUCount, m.maxGPU)
		candidate.FinishedAt = &submittedAt
	}
	saved, created, err := m.store.Accept(ctx, input, candidate, gate)
	if err != nil || !created || verificationErr != nil || saved.Status.Terminal() {
		return saved, created, err
	}

	return m.reconcileAcceptedTask(ctx, saved), true, nil
}

// Run checks the original namespace on startup and on each periodic scan.
func (m *Manager) Run(ctx context.Context, interval time.Duration) {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for ctx.Err() == nil {
		if err := m.syncCluster(ctx); err != nil && ctx.Err() == nil {
			slog.Warn("cluster reconciliation deferred", "error", err)
		}
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

func (m *Manager) syncCluster(ctx context.Context) error {
	binding, clusterErr := m.verifyCluster(ctx, clusterTimeout)
	pending, err := m.store.List(ctx, true)
	if err != nil {
		m.markStale()
		return err
	}
	var round reconciliationRound
	if clusterErr == nil {
		round.pods = m.readPodSnapshot(ctx)
	}
	if clusterErr != nil || round.pods.err != nil {
		m.markStale()
	}
	for _, t := range pending {
		if clusterErr != nil && (t.CancelRequestedAt == nil || t.CreateAttempted) {
			continue
		}
		attempt, cancel := context.WithTimeout(ctx, clusterTimeout)
		_, err := m.reconcileTask(attempt, t.ID, &round)
		cancel()
		if errors.Is(err, ErrClusterMismatch) || errors.Is(err, errClusterUnavailable) {
			clusterErr = err
			m.markStale()
			continue
		}
		if err != nil && ctx.Err() == nil {
			slog.Warn("task reconciliation deferred", "task_id", t.ID, "error", err)
		}
	}
	m.archiveTerminalJobs(ctx, round.terminalJobs, clusterErr == nil, nil)
	if clusterErr != nil {
		return clusterErr
	}
	if round.pods.err != nil {
		return round.pods.err
	}

	sample, cancel := context.WithTimeout(ctx, clusterTimeout)
	defer cancel()
	if err := m.refreshSnapshot(sample, binding, round.pods); err != nil {
		m.markStale()
		return err
	}
	return nil
}
