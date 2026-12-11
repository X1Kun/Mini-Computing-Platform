package task_test

import (
	"context"
	"errors"
	"net/http"
	"path/filepath"
	"reflect"
	"testing"
	"time"

	"github.com/X1Kun/Mini-Computing-Platform/internal/httpapi"
	"github.com/X1Kun/Mini-Computing-Platform/internal/task"
)

type delayedCreate struct {
	task.Cluster
	started chan<- task.Task
	release <-chan struct{}
	result  chan<- error
}

func (d delayedCreate) CreateJob(ctx context.Context, row task.Task) (task.Job, error) {
	d.started <- row
	// The API server can finish an already-issued request after its caller times out.
	<-d.release
	job, err := d.Cluster.CreateJob(ctx, row)
	d.result <- err
	return job, err
}

func TestLateCreateKeepsArchivedJobAndTask(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "tasks.db")
	firstDB, secondDB := open(t, path), open(t, path)
	cluster := newCluster()
	started := make(chan task.Task, 1)
	release := make(chan struct{})
	result := make(chan error, 1)
	first := manager(firstDB, delayedCreate{Cluster: cluster, started: started, release: release, result: result})
	submissionDone := make(chan error, 1)
	go func() {
		_, _, err := first.Submit(ctx, task.Submission{Key: "late-create", Name: "Late create", GPUCount: 4})
		submissionDone <- err
	}()
	released := false
	t.Cleanup(func() {
		if !released {
			close(release)
		}
	})

	attempt := awaitRecovery(t, started)
	before, err := firstDB.Get(ctx, attempt.ID)
	if err != nil || !before.CreateAttempted || before.Version != attempt.Version || before.JobUID != "" {
		t.Fatalf("Create was issued without a persisted attempt: %+v, err=%v", before, err)
	}
	if _, err := cluster.GetJob(ctx, before.JobName); !errors.Is(err, task.ErrJobNotFound) {
		t.Fatalf("expected the Job to be absent while the first Create is held: %v", err)
	}
	stop := run(t, manager(secondDB, cluster))
	confirmed := waitTask(t, secondDB, before.ID, func(row task.Task) bool { return row.JobUID != "" })
	cluster.mu.Lock()
	job := cluster.jobs[confirmed.JobName]
	finished := time.Now().UTC().Truncate(time.Millisecond)
	job.Status, job.FinishedAt = task.Completed, &finished
	cluster.jobs[job.Name] = job
	exit := 0
	pod := task.Pod{Name: "original-worker", JobUID: job.UID, Terminal: true, ExitCode: &exit}
	cluster.pods = []task.Pod{pod}
	cluster.mu.Unlock()
	archived := waitTask(t, secondDB, before.ID, func(row task.Task) bool { return row.Status == task.Completed })
	stop()

	close(release)
	released = true
	if err := awaitRecovery(t, result); !errors.Is(err, task.ErrJobAlreadyExists) {
		t.Fatalf("late Create returned %v", err)
	}
	if err := awaitRecovery(t, submissionDone); err != nil {
		t.Fatal(err)
	}
	saved, err := firstDB.Get(ctx, before.ID)
	if err != nil || saved.Version != archived.Version || saved.Status != task.Completed ||
		saved.FinishedAt == nil || !saved.FinishedAt.Equal(finished) || saved.JobUID != job.UID {
		t.Fatalf("late Create changed archived task: %+v, err=%v", saved, err)
	}
	rows, err := firstDB.List(ctx, false)
	if err != nil || len(rows) != 1 || len(cluster.jobs) != 1 ||
		cluster.jobs[job.Name].UID != job.UID || !reflect.DeepEqual(cluster.pods, []task.Pod{pod}) {
		t.Fatalf("late Create changed task, Job, or Pod identity: rows=%+v jobs=%+v pods=%+v err=%v", rows, cluster.jobs, cluster.pods, err)
	}
}

type blockedSuspend struct{ task.Cluster }

func (blockedSuspend) SuspendJob(context.Context, task.Job) (task.Job, error) {
	return task.Job{}, errUnreachable
}

func TestSecondManagerFinishesAcceptedCancellation(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "tasks.db")
	firstDB, secondDB := open(t, path), open(t, path)
	cluster := newCluster()
	first := httpapi.New(manager(firstDB, blockedSuspend{cluster}))
	submitted := responseTask(t, first, "cancel-takeover", payload, http.StatusCreated)
	row, err := firstDB.Get(ctx, submitted.ID)
	if err != nil || row.JobUID == "" {
		t.Fatalf("expected a confirmed Job: %+v, err=%v", row, err)
	}
	cluster.waitForSuspend = true
	cluster.pods = []task.Pod{{Name: "terminating", JobUID: row.JobUID, Node: "worker-a", GPUCount: 4, Terminating: true}}
	accepted := actionTask(t, first, row.ID, "cancel", http.StatusAccepted)
	checkpoint, err := firstDB.Get(ctx, row.ID)
	if err != nil || checkpoint.Phase != task.Canceling || checkpoint.CancelRequestedAt == nil ||
		accepted.CancelRequestedAt == nil || !checkpoint.CancelRequestedAt.Equal(*accepted.CancelRequestedAt) ||
		cluster.jobs[row.JobName].SuspendRequested {
		t.Fatalf("expected durable cancellation before suspension: %+v, err=%v", checkpoint, err)
	}

	second := manager(secondDB, cluster)
	stop := run(t, second)
	wait(t, func() bool {
		job, err := cluster.GetJob(ctx, row.JobName)
		return err == nil && job.SuspendRequested
	})
	cluster.mu.Lock()
	job := cluster.jobs[row.JobName]
	job.Suspended = true
	cluster.jobs[row.JobName] = job
	cluster.mu.Unlock()
	retry := actionTask(t, httpapi.New(second), row.ID, "cancel", http.StatusAccepted)
	if retry.Phase != task.Canceling || retry.CancelRequestedAt == nil || !retry.CancelRequestedAt.Equal(*checkpoint.CancelRequestedAt) {
		t.Fatalf("cancellation changed while a Pod was still terminating: %+v", retry)
	}
	cluster.mu.Lock()
	cluster.pods = nil
	cluster.mu.Unlock()
	canceled := waitTask(t, secondDB, row.ID, func(row task.Task) bool { return row.Status == task.Canceled })
	stop()
	if canceled.JobUID != row.JobUID || canceled.CancelRequestedAt == nil ||
		!canceled.CancelRequestedAt.Equal(*checkpoint.CancelRequestedAt) || canceled.FinishedAt == nil {
		t.Fatalf("takeover changed the Job or cancellation timestamp: %+v", canceled)
	}
}

func awaitRecovery[T any](t *testing.T, ready <-chan T) T {
	t.Helper()
	select {
	case result := <-ready:
		return result
	case <-time.After(20 * time.Second):
		t.Fatal("timed out waiting for recovery checkpoint")
		var zero T
		return zero
	}
}
