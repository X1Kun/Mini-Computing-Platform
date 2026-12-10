package task

import (
	"context"
	"time"
)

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

func (m *Manager) refreshSnapshot(ctx context.Context) error {
	binding, err := m.verifyCluster(ctx, clusterTimeout)
	if err != nil {
		return err
	}
	nodes, err := m.cluster.Nodes(ctx)
	if err != nil {
		return err
	}
	pods, err := m.cluster.Pods(ctx, "")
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
	for _, pod := range pods {
		if !pod.Terminal && pod.Node != "" && jobUIDs[pod.JobUID] {
			allocated[pod.Node] += pod.GPUCount
		}
	}
	now := time.Now().UTC()
	snapshot := Snapshot{State: "live", ObservedAt: &now, Nodes: make([]NodeUsage, 0, len(m.workers))}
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
