package task_test

import (
	"context"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"github.com/X1Kun/Mini-Computing-Platform/internal/httpapi"
	"github.com/X1Kun/Mini-Computing-Platform/internal/task"
)

func TestSharedPodListFailureRetainsTaskAndGPUObservations(t *testing.T) {
	ctx := context.Background()
	db := open(t, filepath.Join(t.TempDir(), "tasks.db"))
	cluster := newCluster()
	m := manager(db, cluster)
	h := httpapi.New(m)
	first := responseTask(t, h, "one", payload, 201)
	second := responseTask(t, h, "two", `{"name":"Second","gpu_count":2}`, 201)
	a, b := cluster.jobs["task-"+first.ID], cluster.jobs["task-"+second.ID]
	cluster.pods = []task.Pod{
		{JobUID: a.UID, Node: "worker-a", GPUCount: 4, WorkerRunning: true},
		{JobUID: b.UID, Node: "worker-b", GPUCount: 2, WorkerRunning: true},
	}
	stop := runWithInterval(t, m, time.Hour)
	wait(t, func() bool { return overview(t, m).Cluster.State == "live" })
	stop()
	before := overview(t, m).Cluster
	running, err := db.Get(ctx, first.ID)
	if err != nil || running.Status != task.Running || running.ObservedAt == nil {
		t.Fatalf("expected a running task before the failed read: %+v, %v", running, err)
	}

	cluster.podsError = context.DeadlineExceeded
	cluster.podLists = nil
	b.Status = task.Completed
	cluster.jobs[b.Name] = b
	stop = runWithInterval(t, m, time.Hour)
	wait(t, func() bool { return overview(t, m).Cluster.State == "stale" })
	stop()

	after := overview(t, m).Cluster
	if after.ObservedAt == nil || !after.ObservedAt.Equal(*before.ObservedAt) ||
		after.Nodes[0].Allocated == nil || *after.Nodes[0].Allocated != 4 ||
		after.Nodes[1].Allocated == nil || *after.Nodes[1].Allocated != 2 {
		t.Fatalf("failed Pod list changed the last known allocations: %+v", after)
	}
	current, err := db.Get(ctx, first.ID)
	if err != nil || current.Status != task.Running || current.Version != running.Version ||
		current.ObservedAt == nil || !current.ObservedAt.Equal(*running.ObservedAt) {
		t.Fatalf("failed Pod list changed task observation: %+v, %v", current, err)
	}
	completed, err := db.Get(ctx, second.ID)
	if err != nil || completed.Status != task.Completed || completed.FinishedAt == nil {
		t.Fatalf("authoritative Job result was lost: %+v, %v", completed, err)
	}
	if !slices.Equal(cluster.podLists, []string{""}) {
		t.Fatalf("failed round made unexpected Pod reads: %q", cluster.podLists)
	}
}

func TestOlderPodSnapshotDoesNotOverwriteNewerTaskObservation(t *testing.T) {
	ctx := context.Background()
	db := open(t, filepath.Join(t.TempDir(), "tasks.db"))
	cluster := newCluster()
	m := manager(db, cluster)
	h := httpapi.New(m)
	submitted := responseTask(t, h, "one", payload, 201)
	var writeErr error
	var updated bool
	cluster.beforeGetJob = func() {
		// The shared empty Pod list was collected before this newer observation.
		var row task.Task
		row, writeErr = db.Get(ctx, submitted.ID)
		if writeErr == nil {
			now := time.Now().UTC()
			row.Status, row.Node, row.ObservedAt = task.Running, "worker-a", &now
			updated, writeErr = db.Update(ctx, row)
		}
	}

	stop := runWithInterval(t, m, time.Hour)
	wait(t, func() bool { return overview(t, m).Cluster.State == "live" })
	stop()
	row, err := db.Get(ctx, submitted.ID)
	if err != nil || writeErr != nil || !updated || row.Status != task.Running ||
		row.ObservedAt == nil || !row.ObservedAt.After(*overview(t, m).Cluster.ObservedAt) {
		t.Fatalf("older snapshot replaced a newer task observation: %+v, write=%v, read=%v", row, writeErr, err)
	}
}
