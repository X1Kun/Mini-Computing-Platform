package task

import (
	"context"
	"time"
)

type podSnapshot struct {
	startedAt  time.Time
	observedAt time.Time
	pods       []Pod
	byJob      map[string][]Pod
	err        error
}

func (m *Manager) readPodSnapshot(ctx context.Context) podSnapshot {
	sample, cancel := context.WithTimeout(ctx, clusterTimeout)
	defer cancel()
	startedAt := time.Now().UTC()
	pods, err := m.cluster.Pods(sample, "")
	if err != nil {
		return podSnapshot{err: err}
	}
	snapshot := podSnapshot{
		startedAt: startedAt, observedAt: time.Now().UTC(), pods: pods,
		byJob: make(map[string][]Pod),
	}
	for _, pod := range pods {
		snapshot.byJob[pod.JobUID] = append(snapshot.byJob[pod.JobUID], pod)
	}
	return snapshot
}

func (m *Manager) Overview(ctx context.Context) (Overview, error) {
	tasks, err := m.store.List(ctx, false)
	if err != nil {
		return Overview{}, err
	}
	m.snapshotMu.RLock()
	defer m.snapshotMu.RUnlock()
	return Overview{Tasks: tasks, Cluster: m.snapshot}, nil
}

func (m *Manager) markStale() {
	m.snapshotMu.Lock()
	defer m.snapshotMu.Unlock()
	if m.snapshot.ObservedAt != nil {
		m.snapshot.State = "stale"
	}
}

func (m *Manager) refreshSnapshot(ctx context.Context, binding Binding, sample podSnapshot) error {
	nodes, err := m.cluster.Nodes(ctx)
	if err != nil {
		return err
	}
	tasks, err := m.store.List(ctx, false)
	if err != nil {
		return err
	}
	jobUIDs := make(map[string]bool, len(tasks))
	for _, t := range tasks {
		if t.JobUID != "" && t.Namespace == binding.Namespace {
			jobUIDs[t.JobUID] = true
		}
	}
	allocated := make(map[string]int, len(nodes))
	for _, pod := range sample.pods {
		if !pod.Terminal && pod.Node != "" && jobUIDs[pod.JobUID] {
			allocated[pod.Node] += pod.GPUCount
		}
	}
	snapshot := Snapshot{State: "live", ObservedAt: &sample.observedAt, Nodes: make([]NodeUsage, 0, len(m.workers))}
	for _, worker := range m.workers {
		used, available := allocated[worker.Name], false
		usage := NodeUsage{Worker: worker, Allocated: &used, Available: &available}
		for _, node := range nodes {
			if node.Name == worker.Name {
				total := node.Allocatable
				usage.Allocatable, available = &total, node.Available
				break
			}
		}
		snapshot.Nodes = append(snapshot.Nodes, usage)
	}
	m.snapshotMu.Lock()
	m.snapshot = snapshot
	m.snapshotMu.Unlock()
	return nil
}
