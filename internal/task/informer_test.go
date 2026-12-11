package task_test

import (
	"context"
	"errors"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/X1Kun/Mini-Computing-Platform/internal/task"
)

type controlledWatch struct {
	mu        sync.Mutex
	enqueue   func(string)
	interrupt func()
	sample    task.WatchSnapshot
	ready     bool
}

func (w *controlledWatch) Run(ctx context.Context, enqueue func(string), interrupt func()) {
	w.mu.Lock()
	w.enqueue, w.interrupt = enqueue, interrupt
	w.mu.Unlock()
	<-ctx.Done()
}

func (w *controlledWatch) Snapshot() (task.WatchSnapshot, bool) {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.sample, w.ready
}

func (w *controlledWatch) publish(sample task.WatchSnapshot, key string, events int) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.sample, w.ready = sample, true
	for range events {
		w.enqueue(key)
	}
}

func (w *controlledWatch) disconnect() {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.ready = false
	w.interrupt()
}

func runInformerTest(t *testing.T, m *task.Manager, w *controlledWatch, audit time.Duration) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		m.RunInformer(ctx, w, 50*time.Millisecond, audit)
	}()
	t.Cleanup(func() {
		cancel()
		<-done
	})
	wait(t, func() bool {
		w.mu.Lock()
		defer w.mu.Unlock()
		return w.enqueue != nil
	})
}

func watched(job task.Job, at time.Time, pods ...task.Pod) task.WatchSnapshot {
	return task.WatchSnapshot{
		Jobs: map[string]task.WatchedJob{job.Name: {Job: job, At: at}},
		Pods: pods, PodsListedAt: at, PodsObservedAt: at,
	}
}

type watchedNodeCluster struct {
	*fakeCluster
	aUnavailable atomic.Bool
}

func (c *watchedNodeCluster) Nodes(ctx context.Context) ([]task.Node, error) {
	nodes, err := c.fakeCluster.Nodes(ctx)
	nodes[0].Available = !c.aUnavailable.Load()
	return nodes, err
}

func TestInformerRetainsSourceTimeAndTerminatingAllocation(t *testing.T) {
	ctx := context.Background()
	db := open(t, filepath.Join(t.TempDir(), "tasks.db"))
	cluster := &watchedNodeCluster{fakeCluster: newCluster()}
	manager := manager(db, cluster)
	row, _, err := manager.Submit(ctx, task.Submission{Name: "GPU task", GPUCount: 4, Key: "informer"})
	if err != nil {
		t.Fatal(err)
	}
	job := cluster.jobs[row.JobName]
	cluster.podsError = errUnreachable
	source := new(controlledWatch)
	runInformerTest(t, manager, source, time.Hour)
	if got := overview(t, manager).Cluster; got.State != "unknown" || got.ObservedAt != nil {
		t.Fatalf("initial failed reads published an overview: %+v", got)
	}

	running := task.Pod{JobUID: job.UID, Node: "worker-a", GPUCount: 4, WorkerRunning: true}
	foreign := task.Pod{JobUID: "foreign-job", Node: "worker-b", GPUCount: 2, WorkerRunning: true}
	at := time.Now().UTC()
	source.publish(watched(job, at, running, foreign), row.ID, 20)
	waitTask(t, db, row.ID, func(row task.Task) bool { return row.Status == task.Running })
	wait(t, func() bool {
		got := overview(t, manager).Cluster
		return got.State == "live" && got.ObservedAt.Equal(at) &&
			*got.Nodes[0].Allocated == 4 && *got.Nodes[1].Allocated == 0
	})
	cluster.aUnavailable.Store(true)
	wait(t, func() bool {
		got := overview(t, manager).Cluster
		return got.State == "live" && got.ObservedAt.Equal(at) && !*got.Nodes[0].Available
	})

	source.disconnect()
	cluster.mu.Lock()
	cluster.uid = "different-namespace-uid"
	cluster.mu.Unlock()
	foreignJob := job
	foreignJob.UID, foreignJob.Status = "foreign-job", task.Failed
	source.publish(watched(foreignJob, time.Now().UTC(), foreign), row.ID, 3)
	wait(t, func() bool {
		binding, err := db.Binding(ctx)
		return err == nil && binding.Mismatch
	})
	if got := overview(t, manager).Cluster; got.State != "stale" || !got.ObservedAt.Equal(at) || *got.Nodes[0].Allocated != 4 {
		t.Fatalf("namespace replacement changed the last trusted overview: %+v", got)
	}
	if _, _, err := manager.Submit(ctx, task.Submission{Name: "blocked", GPUCount: 1, Key: "blocked"}); !errors.Is(err, task.ErrClusterMismatch) {
		t.Fatalf("namespace mismatch allowed a submission: %v", err)
	}
	if got, _ := db.Get(ctx, row.ID); got.Status != task.Running || got.JobUID != job.UID {
		t.Fatalf("foreign Job changed the saved task: %+v", got)
	}

	cluster.mu.Lock()
	cluster.uid = "namespace-1"
	cluster.mu.Unlock()
	job.Status = task.Failed
	running.Terminating = true
	archivedAt := time.Now().UTC()
	source.publish(watched(job, archivedAt, running), row.ID, 2)
	archived := waitTask(t, db, row.ID, func(row task.Task) bool { return row.Status == task.Failed })
	if !archived.ObservedAt.Equal(archivedAt) {
		t.Fatalf("terminal archive lost its source observation time: %+v", archived)
	}
	wait(t, func() bool {
		got := overview(t, manager).Cluster
		return got.State == "live" && got.ObservedAt.Equal(archivedAt) && *got.Nodes[0].Allocated == 4
	})
	source.publish(watched(job, time.Now().UTC()), row.ID, 1)
	wait(t, func() bool { return *overview(t, manager).Cluster.Nodes[0].Allocated == 0 })
	if got, _ := db.Get(ctx, row.ID); got.Version != archived.Version || got.Status != task.Failed {
		t.Fatalf("Pod deletion changed the archived result: %+v", got)
	}
}

type conflictWatchedUpdate struct {
	task.Store
	collideAt time.Time
	blocked   chan task.Task
	resume    chan struct{}
}

func (s *conflictWatchedUpdate) Update(ctx context.Context, row task.Task) (bool, error) {
	if row.ObservedAt != nil && row.ObservedAt.Equal(s.collideAt) {
		select {
		case s.blocked <- row:
		case <-ctx.Done():
			return false, ctx.Err()
		}
		select {
		case <-s.resume:
		case <-ctx.Done():
			return false, ctx.Err()
		}
	}
	return s.Store.Update(ctx, row)
}

func TestInformerDiscardsObservationOnRowConflict(t *testing.T) {
	ctx := context.Background()
	db := open(t, filepath.Join(t.TempDir(), "tasks.db"))
	cluster := newCluster()
	row, _, err := manager(db, cluster).Submit(ctx, task.Submission{Name: "Concurrent updates", GPUCount: 1, Key: "conflict"})
	if err != nil {
		t.Fatal(err)
	}
	job := cluster.jobs[row.JobName]
	store := &conflictWatchedUpdate{Store: db, blocked: make(chan task.Task, 1), resume: make(chan struct{})}
	m := manager(store, cluster)
	source := new(controlledWatch)
	runInformerTest(t, m, source, time.Hour)
	wait(t, func() bool { return overview(t, m).Cluster.State == "live" })
	// Publish the old sample after startup, then pause immediately before its
	// compare-and-swap so another copy of the store can save a newer state.
	store.collideAt = time.Now().UTC()
	source.publish(watched(job, store.collideAt, task.Pod{JobUID: job.UID, Reason: "Unschedulable"}), row.ID, 1)
	old := awaitRecovery(t, store.blocked)
	newer := old
	at := time.Now().UTC()
	newer.Status, newer.Phase, newer.Node, newer.Reason, newer.ObservedAt = task.Running, "", "worker-a", "", &at
	if saved, err := db.Update(ctx, newer); err != nil || !saved {
		t.Fatalf("could not save competing row version: saved=%t, %v", saved, err)
	}
	next := time.Now().UTC()
	source.publish(watched(job, next, task.Pod{JobUID: job.UID, Node: "worker-a", WorkerRunning: true}), row.ID, 1)
	close(store.resume)
	result := waitTask(t, db, row.ID, func(row task.Task) bool {
		return row.ObservedAt != nil && row.ObservedAt.Equal(next)
	})
	if result.Status != task.Running || result.Version != old.Version+2 {
		t.Fatalf("losing observation was committed or latest cache state was skipped: %+v", result)
	}
}

type holdTaskRead struct {
	task.Store
	key     string
	reads   atomic.Int32
	entered chan struct{}
	resume  chan struct{}
}

func (s *holdTaskRead) Get(ctx context.Context, id string) (task.Task, error) {
	if id == s.key {
		read := s.reads.Add(1)
		if read == 2 {
			close(s.entered)
			select {
			case <-s.resume:
			case <-ctx.Done():
				return task.Task{}, ctx.Err()
			}
		}
	}
	return s.Store.Get(ctx, id)
}

func TestInformerCoalescesEventsAndRevisitsChangedTask(t *testing.T) {
	ctx := context.Background()
	db := open(t, filepath.Join(t.TempDir(), "tasks.db"))
	cluster := newCluster()
	accepted, _, err := manager(db, cluster).Submit(ctx, task.Submission{Name: "GPU task", GPUCount: 4, Key: "coalesced"})
	if err != nil {
		t.Fatal(err)
	}
	job := cluster.jobs[accepted.JobName]
	store := &holdTaskRead{Store: db, key: accepted.ID, entered: make(chan struct{}), resume: make(chan struct{})}
	m := manager(store, cluster)
	source := new(controlledWatch)
	runInformerTest(t, m, source, time.Hour)
	// The first read belongs to startup recovery. The second is the first
	// queued reconciliation. Notify it again while that pass is in flight.
	wait(t, func() bool { return overview(t, m).Cluster.State == "live" })
	at := time.Now().UTC()
	source.publish(watched(job, at, task.Pod{JobUID: job.UID, Reason: "Unschedulable"}), accepted.ID, 40)
	awaitRecovery(t, store.entered)
	start := time.Now().UTC()
	source.publish(watched(job, start, task.Pod{JobUID: job.UID, Node: "worker-a", WorkerRunning: true}), accepted.ID, 20)
	close(store.resume)
	row := waitTask(t, db, accepted.ID, func(row task.Task) bool { return row.Status == task.Running })
	if !row.ObservedAt.Equal(start) || store.reads.Load() != 3 {
		t.Fatalf("duplicate notifications created extra reads or lost the latest state: reads=%d row=%+v", store.reads.Load(), row)
	}
	// A delayed sample must neither regress RUNNING nor rewrite its timestamp.
	source.publish(watched(job, at), accepted.ID, 1)
	wait(t, func() bool { return store.reads.Load() == 4 })
	if current, _ := db.Get(ctx, accepted.ID); current.Version != row.Version || !current.ObservedAt.Equal(start) {
		t.Fatalf("delayed observation rewrote the saved state: %+v", current)
	}
}

func TestInformerLiveAuditsRecoverIntentsWithoutEvents(t *testing.T) {
	ctx := context.Background()
	db := open(t, filepath.Join(t.TempDir(), "tasks.db"))
	cluster := newCluster()
	api := manager(db, cluster)
	running, _, err := api.Submit(ctx, task.Submission{Name: "Cancel me", GPUCount: 2, Key: "cancel-me"})
	if err != nil || running.JobUID == "" {
		t.Fatalf("submit cancellation target: %+v %v", running, err)
	}
	var canSuspend atomic.Bool
	cluster.beforeSuspend = func(task.Job) error {
		if !canSuspend.Load() {
			return errUnreachable
		}
		return nil
	}
	cancel, _, err := api.Cancel(ctx, running.ID)
	if err != nil || cancel.CancelRequestedAt == nil || cancel.Phase != task.Canceling {
		t.Fatalf("cancel intent missing: %+v %v", cancel, err)
	}
	cluster.createError = errUnreachable
	missing, _, err := api.Submit(ctx, task.Submission{Name: "Create me", GPUCount: 4, Key: "create-me"})
	if err != nil || missing.JobUID != "" || missing.Phase != task.Submitting {
		t.Fatalf("submission intent missing: %+v %v", missing, err)
	}
	cluster.createError = nil

	// No notifications arrive. The initial audit creates the missing Job and
	// the next periodic audit can finish the previously blocked cancellation.
	runInformerTest(t, manager(db, cluster), new(controlledWatch), 250*time.Millisecond)
	created := waitTask(t, db, missing.ID, func(row task.Task) bool { return row.JobUID != "" })
	if created.JobName != missing.JobName || !created.SubmittedAt.Equal(missing.SubmittedAt) {
		t.Fatalf("startup audit changed the accepted submission: %+v", created)
	}
	canSuspend.Store(true)
	canceled := waitTask(t, db, running.ID, func(row task.Task) bool { return row.Status == task.Canceled })
	if canceled.JobUID != running.JobUID || !canceled.CancelRequestedAt.Equal(*cancel.CancelRequestedAt) {
		t.Fatalf("periodic audit changed the accepted cancellation: %+v", canceled)
	}
}
