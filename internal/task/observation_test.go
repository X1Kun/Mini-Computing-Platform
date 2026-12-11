package task_test

import (
	"context"
	"path/filepath"
	"slices"
	"sync"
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
	third := responseTask(t, h, "three", payload, 201)
	a, b := cluster.jobs["task-"+first.ID], cluster.jobs["task-"+second.ID]
	c := cluster.jobs["task-"+third.ID]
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
	if !slices.Equal(cluster.podLists, []string{""}) {
		t.Fatalf("ordinary round should share one Pod read, got %q", cluster.podLists)
	}

	cluster.podsError = context.DeadlineExceeded
	cluster.podLists = nil
	b.Status = task.Completed
	c.Status = task.Failed
	cluster.jobs[b.Name], cluster.jobs[c.Name] = b, c
	var jobReads, podReads int
	fallbackStarted := make(chan int, 1)
	release := make(chan struct{})
	unblock := sync.OnceFunc(func() { close(release) })
	defer unblock()
	cluster.beforeGetJob = func() { jobReads++ }
	cluster.beforePods = func() {
		podReads++
		if podReads == 2 {
			fallbackStarted <- jobReads
			<-release
		}
	}
	stop = runWithInterval(t, m, time.Hour)
	if reads := awaitRecovery(t, fallbackStarted); reads != 3 {
		t.Fatalf("fallback started before the Job reads finished: got %d, want 3", reads)
	}

	after := overview(t, m).Cluster
	if after.State != "stale" || after.ObservedAt == nil || !after.ObservedAt.Equal(*before.ObservedAt) ||
		after.Nodes[0].Allocated == nil || *after.Nodes[0].Allocated != 4 ||
		after.Nodes[1].Allocated == nil || *after.Nodes[1].Allocated != 2 {
		t.Fatalf("failed Pod list changed the last known allocations: %+v", after)
	}
	current, err := db.Get(ctx, first.ID)
	if err != nil || current.Status != task.Running || current.Version != running.Version ||
		current.ObservedAt == nil || !current.ObservedAt.Equal(*running.ObservedAt) {
		t.Fatalf("failed Pod list changed task observation: %+v, %v", current, err)
	}
	unblock()
	waitTask(t, db, second.ID, func(row task.Task) bool { return row.Status == task.Completed && row.FinishedAt != nil })
	waitTask(t, db, third.ID, func(row task.Task) bool { return row.Status == task.Failed && row.FinishedAt != nil })
	stop()
	if !slices.Equal(cluster.podLists, []string{"", ""}) {
		t.Fatalf("failed round made unexpected Pod reads: %q", cluster.podLists)
	}
}

func TestJobResultKeepsNodeWhenWorkerNeverStarts(t *testing.T) {
	for _, scenario := range []struct {
		name       string
		podInFirst bool
	}{
		{name: "binding in the shared snapshot", podInFirst: true},
		{name: "binding in the live fallback"},
	} {
		t.Run(scenario.name, func(t *testing.T) {
			db := open(t, filepath.Join(t.TempDir(), "tasks.db"))
			cluster := newCluster()
			m := manager(db, cluster)
			submitted := responseTask(t, httpapi.New(m), "no-worker", payload, 201)
			job := cluster.jobs["task-"+submitted.ID]
			job.Status, job.Reason = task.Failed, "BackoffLimitExceeded"
			cluster.jobs[job.Name] = job
			// The bound Pod failed in initialization, so there is no worker container status.
			bound := []task.Pod{{JobUID: job.UID, Name: "init-failed", Node: "worker-a", Terminal: true}}
			if scenario.podInFirst {
				cluster.pods = bound
				cluster.beforeGetJob = func() { cluster.podsError = context.DeadlineExceeded }
			} else {
				cluster.beforeGetJob = func() { cluster.pods = bound }
			}

			stop := runWithInterval(t, m, time.Hour)
			archived := waitTask(t, db, submitted.ID, func(row task.Task) bool { return row.Status == task.Failed })
			stop()
			if archived.Node != "worker-a" || archived.StartedAt != nil || archived.ExitCode != nil ||
				archived.Reason != job.Reason || archived.FinishedAt == nil {
				t.Fatalf("archive lost the binding or added worker details: %+v", archived)
			}
		})
	}
}

func TestJobResultUsesLiveWorkerDetailsWhenSharedPodsAreBehind(t *testing.T) {
	for _, scenario := range []struct {
		name       string
		liveError  error
		incomplete bool
	}{
		{name: "worker terminates after snapshot"},
		{name: "live lookup fails", liveError: context.DeadlineExceeded},
		{name: "live lookup has no exit code", incomplete: true},
	} {
		t.Run(scenario.name, func(t *testing.T) {
			ctx := context.Background()
			db := open(t, filepath.Join(t.TempDir(), "tasks.db"))
			cluster := newCluster()
			m := manager(db, cluster)
			submitted := responseTask(t, httpapi.New(m), "terminal", payload, 201)
			row, err := db.Get(ctx, submitted.ID)
			if err != nil {
				t.Fatal(err)
			}
			started := time.Now().UTC().Add(-time.Minute).Truncate(time.Millisecond)
			finished := started.Add(30 * time.Second)
			exit := 7
			row.Reason, row.Message = "Unschedulable", "previous scheduling message"
			if scenario.liveError != nil || scenario.incomplete {
				row.StartedAt, row.ExitCode = &started, &exit
			}
			if updated, err := db.Update(ctx, row); err != nil || !updated {
				t.Fatalf("save prior observation: updated=%t err=%v", updated, err)
			}
			cluster.pods = []task.Pod{{
				Name: "worker", JobUID: row.JobUID, Reason: "Unschedulable", Message: "snapshot scheduling message",
			}}
			cluster.beforeGetJob = func() {
				job := cluster.jobs[row.JobName]
				job.Status, job.FinishedAt = task.Failed, &finished
				cluster.jobs[job.Name] = job
				cluster.podsError = scenario.liveError
				if scenario.incomplete {
					return
				}
				cluster.pods = []task.Pod{{
					Name: "worker", JobUID: row.JobUID, Node: "worker-a",
					Terminal: true, StartedAt: &started, ExitCode: &exit, Reason: "Error",
				}}
			}

			stop := runWithInterval(t, m, time.Hour)
			result := waitTask(t, db, row.ID, func(t task.Task) bool { return t.Status == task.Failed })
			stop()
			wantReason := "Error"
			if scenario.liveError != nil || scenario.incomplete {
				wantReason = ""
			}
			if result.StartedAt == nil || !result.StartedAt.Equal(started) ||
				result.FinishedAt == nil || !result.FinishedAt.Equal(finished) ||
				result.ExitCode == nil || *result.ExitCode != exit ||
				result.Reason != wantReason || result.Message != "" {
				t.Fatalf("incorrect archived result: %+v", result)
			}
			if !slices.Equal(cluster.podLists, []string{"", ""}) {
				t.Fatalf("expected shared and live Pod reads, got %q", cluster.podLists)
			}
		})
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
