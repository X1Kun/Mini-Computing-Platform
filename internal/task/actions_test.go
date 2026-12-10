package task_test

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"testing"
	"time"

	"github.com/X1Kun/Mini-Computing-Platform/internal/httpapi"
	"github.com/X1Kun/Mini-Computing-Platform/internal/task"
)

func actionRequest(t *testing.T, handler http.Handler, id, action string, status int) *httptest.ResponseRecorder {
	t.Helper()
	req := httptest.NewRequest(http.MethodPost, "/api/tasks/"+id+"/"+action, nil)
	response := httptest.NewRecorder()
	handler.ServeHTTP(response, req)
	if response.Code != status {
		t.Fatalf("%s got %d, want %d: %s", action, response.Code, status, response.Body)
	}
	return response
}

func actionTask(t *testing.T, handler http.Handler, id, action string, status int) task.Task {
	t.Helper()
	response := actionRequest(t, handler, id, action, status)
	var result task.Task
	if err := json.Unmarshal(response.Body.Bytes(), &result); err != nil || result.ID != id {
		t.Fatalf("unexpected task response %s: %v", response.Body, err)
	}
	return result
}

func actionError(t *testing.T, handler http.Handler, id, action string, status int, code string, retryable bool) {
	t.Helper()
	response := actionRequest(t, handler, id, action, status)
	var result struct {
		Error struct {
			Code      string
			Retryable bool
		}
	}
	if err := json.Unmarshal(response.Body.Bytes(), &result); err != nil ||
		result.Error.Code != code || result.Error.Retryable != retryable {
		t.Fatalf("unexpected action error %s: %v", response.Body, err)
	}
}

type failCancellationArchive struct{ task.Store }

func (f failCancellationArchive) Update(ctx context.Context, candidate task.Task) (bool, error) {
	if candidate.Status == task.Canceled {
		return false, errors.New("test stopped before archiving cancellation")
	}
	return f.Store.Update(ctx, candidate)
}

func TestCancellationRecoversWithoutClusterWhenCreateWasNeverAttempted(t *testing.T) {
	path := filepath.Join(t.TempDir(), "tasks.db")
	db := open(t, path)
	cluster := newCluster()
	h := httpapi.New(manager(failCancellationArchive{Store: db}, cluster))
	responseTask(t, h, "over-capacity", `{"name":"Too large","gpu_count":6}`, 201)
	cluster.unavailable = true
	submitted := responseTask(t, h, "offline", payload, 202)

	canceling := actionTask(t, h, submitted.ID, "cancel", 202)
	if canceling.Phase != task.Canceling || canceling.CancelRequestedAt == nil || cluster.createCalls != 0 {
		t.Fatalf("cancellation was not persisted independently of the cluster: %+v", canceling)
	}
	if replay := responseTask(t, h, "offline", payload, 202); replay.ID != submitted.ID || replay.Phase != task.Canceling {
		t.Fatalf("submission replay lost cancellation: %+v", replay)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}

	reopened := open(t, path)
	restarted := manager(reopened, cluster)
	stop := run(t, restarted)
	canceled := waitTask(t, reopened, submitted.ID, func(t task.Task) bool { return t.Status == task.Canceled })
	stop()
	if canceled.JobUID != "" || canceled.CreateAttempted || canceled.CancelRequestedAt == nil ||
		!canceled.CancelRequestedAt.Equal(*canceling.CancelRequestedAt) || cluster.createCalls != 0 {
		t.Fatalf("restart changed the original cancellation: %+v", canceled)
	}
	h = httpapi.New(restarted)
	actionTask(t, h, submitted.ID, "cancel", 200)
	if replay := responseTask(t, h, "offline", payload, 200); replay.ID != submitted.ID || replay.Status != task.Canceled {
		t.Fatalf("submission replay lost the canceled result: %+v", replay)
	}
}

func TestCancellationWriteContentionDoesNotSuspendJob(t *testing.T) {
	path := filepath.Join(t.TempDir(), "tasks.db")
	db := open(t, path)
	cluster := newCluster()
	h := httpapi.New(manager(db, cluster))
	submitted := responseTask(t, h, "locked-cancel", payload, 201)

	connection, err := sql.Open("sqlite3", path+"?_txlock=immediate")
	if err != nil {
		t.Fatal(err)
	}
	defer connection.Close()
	lock, err := connection.Begin()
	if err != nil {
		t.Fatal(err)
	}
	defer lock.Rollback()

	ctx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
	defer cancel()
	response := httptest.NewRecorder()
	h.ServeHTTP(response, httptest.NewRequest(http.MethodPost, "/api/tasks/"+submitted.ID+"/cancel", nil).WithContext(ctx))
	if response.Code != http.StatusServiceUnavailable || cluster.suspendCalls != 0 {
		t.Fatalf("unconfirmed cancellation touched Kubernetes or returned the wrong response: %d %s", response.Code, response.Body)
	}
	if err := lock.Rollback(); err != nil {
		t.Fatal(err)
	}
	if result := actionTask(t, h, submitted.ID, "cancel", 202); result.Status != task.Canceled {
		t.Fatalf("repeating cancellation after contention did not settle: %+v", result)
	}
}

func TestCancellationReservesNameAfterUnconfirmedCreate(t *testing.T) {
	for _, ordinaryWins := range []bool{false, true} {
		name := "suspended Create wins"
		if ordinaryWins {
			name = "ordinary Create wins"
		}
		t.Run(name, func(t *testing.T) {
			ctx := context.Background()
			db := open(t, filepath.Join(t.TempDir(), "tasks.db"))
			cluster := newCluster()
			cluster.createError = context.DeadlineExceeded
			h := httpapi.New(manager(db, cluster))
			submitted := responseTask(t, h, "unconfirmed", payload, 202)
			row, err := db.Get(ctx, submitted.ID)
			if err != nil || !row.CreateAttempted || row.JobUID != "" {
				t.Fatalf("expected an unconfirmed Create attempt: %+v, %v", row, err)
			}
			cluster.createError = nil
			if ordinaryWins {
				cluster.beforeReserve = func(tk task.Task) {
					if _, err := cluster.CreateJob(ctx, tk); err != nil {
						t.Fatal(err)
					}
				}
			} else {
				cluster.loseCreateAck = true // Also lose the suspended Create acknowledgement.
			}

			canceled := actionTask(t, h, row.ID, "cancel", 202)
			if canceled.Status != task.Canceled || canceled.CancelRequestedAt == nil {
				t.Fatalf("cancellation did not settle: %+v", canceled)
			}
			job, err := cluster.GetJob(ctx, row.JobName)
			if err != nil || job.TaskID != row.ID || !job.Suspended {
				t.Fatalf("cancellation did not reserve the original name: %+v, %v", job, err)
			}
			saved, err := db.Get(ctx, row.ID)
			if err != nil || saved.JobUID != job.UID {
				t.Fatalf("task was not linked to the retained Job: %+v, %v", saved, err)
			}
			if _, err := cluster.CreateJob(ctx, row); !errors.Is(err, task.ErrJobAlreadyExists) {
				t.Fatalf("a late ordinary Create was allowed: %v", err)
			}
			wantSuspendCalls := 0
			if ordinaryWins {
				wantSuspendCalls = 1
			}
			if cluster.suspendCalls != wantSuspendCalls {
				t.Fatalf("unexpected suspend calls: %d", cluster.suspendCalls)
			}
		})
	}
}

func TestCancellationResumesSuspensionOnOriginalClusterAfterRestart(t *testing.T) {
	path := filepath.Join(t.TempDir(), "tasks.db")
	db := open(t, path)
	cluster := newCluster()
	h := httpapi.New(manager(db, cluster))
	submitted := responseTask(t, h, "restart", payload, 201)
	name := "task-" + submitted.ID
	originalJob := cluster.jobs[name]
	cluster.uid = "replacement-namespace"
	pending := actionTask(t, h, submitted.ID, "cancel", 202)
	if pending.Phase != task.Canceling || pending.CancelRequestedAt == nil || cluster.suspendCalls != 0 {
		t.Fatalf("cancellation was not saved without mutating the mismatched cluster: %+v", pending)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	cluster.uid = "namespace-1"
	db = open(t, path)
	stop := run(t, manager(db, cluster))
	canceled := waitTask(t, db, submitted.ID, func(t task.Task) bool { return t.Status == task.Canceled })
	stop()
	if canceled.CancelRequestedAt == nil || !canceled.CancelRequestedAt.Equal(*pending.CancelRequestedAt) ||
		canceled.JobUID != originalJob.UID || !cluster.jobs[name].Suspended || cluster.suspendCalls != 1 {
		t.Fatalf("restart did not suspend the original Job: task=%+v job=%+v", canceled, cluster.jobs[name])
	}
}

func TestCancellationChecksSuspensionAndPodTermination(t *testing.T) {
	db := open(t, filepath.Join(t.TempDir(), "tasks.db"))
	cluster := newCluster()
	cluster.waitForSuspend = true
	m := manager(db, cluster)
	h := httpapi.New(m)
	submitted := responseTask(t, h, "terminating", payload, 201)
	row, err := db.Get(context.Background(), submitted.ID)
	if err != nil || row.JobUID == "" {
		t.Fatalf("expected confirmed Job before any Pod: %+v, %v", row, err)
	}
	actionError(t, h, row.ID, "complete", 409, "TASK_STATE_CONFLICT", false)
	cluster.beforeSuspend = func(task.Job) error {
		current, err := db.Get(context.Background(), row.ID)
		if err != nil || current.CancelRequestedAt == nil || current.Phase != task.Canceling {
			t.Fatalf("Job was patched before accepting cancellation: %+v, %v", current, err)
		}
		return nil
	}
	first := actionTask(t, h, row.ID, "cancel", 202)
	if first.Phase != task.Canceling || first.CancelRequestedAt == nil {
		t.Fatalf("cancellation advanced before the Job controller confirmed suspension: %+v", first)
	}
	job := cluster.jobs[row.JobName]
	job.Suspended = true
	cluster.jobs[row.JobName] = job
	cluster.podsError = errUnreachable
	if result := actionTask(t, h, row.ID, "cancel", 202); result.Phase != task.Canceling {
		t.Fatalf("failed Pod read allowed cancellation to settle: %+v", result)
	}
	cluster.podsError = nil
	cluster.pods = []task.Pod{{JobUID: row.JobUID, Node: workers[0].Name, GPUCount: 4, Terminating: true}}
	repeat := actionTask(t, h, row.ID, "cancel", 202)
	if repeat.Phase != task.Canceling || repeat.CancelRequestedAt == nil ||
		!repeat.CancelRequestedAt.Equal(*first.CancelRequestedAt) {
		t.Fatalf("terminating Pod advanced cancellation or changed its request time: %+v", repeat)
	}

	stop := run(t, m)
	wait(t, func() bool {
		node := overview(t, m).Cluster.Nodes[0]
		return node.Allocated != nil && *node.Allocated == 4
	})
	cluster.mu.Lock()
	cluster.pods[0].Terminal = true
	cluster.mu.Unlock()
	waitTask(t, db, row.ID, func(t task.Task) bool { return t.Status == task.Canceled })
	wait(t, func() bool { return *overview(t, m).Cluster.Nodes[0].Allocated == 0 })
	stop()
	if cluster.suspendCalls != 1 {
		t.Fatalf("repeat cancellation patched the Job %d times", cluster.suspendCalls)
	}
	actionTask(t, h, row.ID, "cancel", 200)
	actionError(t, h, row.ID, "complete", 409, "TASK_STATE_CONFLICT", false)
}

func TestCancellationRechecksJobAfterSuspensionConflict(t *testing.T) {
	db := open(t, filepath.Join(t.TempDir(), "tasks.db"))
	cluster := newCluster()
	h := httpapi.New(manager(db, cluster))
	submitted := responseTask(t, h, "before-conflict", payload, 201)
	name := "task-" + submitted.ID
	cluster.beforeSuspend = func(job task.Job) error {
		job.UID = "replacement"
		cluster.jobs[job.Name] = job
		return task.ErrJobChanged
	}
	if result := actionTask(t, h, submitted.ID, "cancel", 202); result.Reason != "JOB_NAME_CONFLICT" || result.Phase != task.Canceling {
		t.Fatalf("replacement Job was not detected: %+v", result)
	}
	delete(cluster.jobs, name)
	if result := actionTask(t, h, submitted.ID, "cancel", 202); result.Reason != "JOB_MISSING" || result.Phase != task.Canceling {
		t.Fatalf("confirmed missing Job did not remain canceling: %+v", result)
	}
	if cluster.suspendCalls != 1 || cluster.createCalls != 1 {
		t.Fatalf("wrote to a replacement Job: patches=%d creates=%d", cluster.suspendCalls, cluster.createCalls)
	}
}

func TestCompletionRechecksWorkerAndCancellationAfterExec(t *testing.T) {
	ctx := context.Background()
	db := open(t, filepath.Join(t.TempDir(), "tasks.db"))
	cluster := newCluster()
	m := manager(db, cluster)
	h := httpapi.New(m)
	for _, action := range []string{"complete", "cancel"} {
		actionError(t, h, "unknown", action, 404, "TASK_NOT_FOUND", false)
	}
	submitted := responseTask(t, h, "completion", payload, 201)
	row, err := db.Get(ctx, submitted.ID)
	if err != nil {
		t.Fatal(err)
	}
	row.Status = task.Running
	if updated, err := db.Update(ctx, row); err != nil || !updated {
		t.Fatalf("could not seed running task: %v", err)
	}
	cluster.pods = []task.Pod{
		{JobUID: "different-job", Name: "other", WorkerRunning: true},
		{JobUID: row.JobUID, Name: "original-worker", WorkerRunning: true},
	}
	cluster.uid = "different-namespace"
	actionError(t, h, row.ID, "complete", 409, "CLUSTER_MISMATCH", false)
	if len(cluster.signals) != 0 {
		t.Fatal("completion signal was sent to another namespace")
	}
	cluster.uid = "namespace-1"

	cluster.onSignal = func(string) error { return context.DeadlineExceeded }
	actionError(t, h, row.ID, "complete", 503, "ACTION_UNCONFIRMED", true)
	cluster.onSignal = func(string) error {
		exitCode := 0
		cluster.pods[1].WorkerRunning = false
		cluster.pods[1].ExitCode = &exitCode
		return errors.New("container not running")
	}
	if result := actionTask(t, h, row.ID, "complete", 202); result.Phase != task.Finishing {
		t.Fatalf("successful worker exit did not enter FINISHING: %+v", result)
	}
	cluster.pods[1].Terminal = true
	job := cluster.jobs[row.JobName]
	job.Status = task.Completed
	cluster.jobs[row.JobName] = job
	actionTask(t, h, row.ID, "complete", 200)
	actionError(t, h, row.ID, "cancel", 409, "TASK_STATE_CONFLICT", false)
	for _, name := range cluster.signals {
		if name != "original-worker" {
			t.Fatalf("signal sent to unverified Pod %q", name)
		}
	}

	submitted = responseTask(t, h, "race", payload, 201)
	row, err = db.Get(ctx, submitted.ID)
	if err != nil {
		t.Fatal(err)
	}
	row.Status = task.Running
	if updated, err := db.Update(ctx, row); err != nil || !updated {
		t.Fatalf("could not seed running task: %v", err)
	}
	cluster.pods = []task.Pod{{JobUID: row.JobUID, Name: "race-worker", WorkerRunning: true}}
	cluster.onSignal = func(string) error {
		if _, err := db.RequestCancel(ctx, row.ID, time.Now().UTC()); err != nil {
			t.Fatal(err)
		}
		job := cluster.jobs[row.JobName]
		job.Status = task.Completed
		cluster.jobs[row.JobName] = job
		cluster.pods[0].Terminal = true
		return context.DeadlineExceeded
	}
	actionError(t, h, row.ID, "complete", 409, "TASK_STATE_CONFLICT", false)
	if result := actionTask(t, h, row.ID, "cancel", 202); result.Status != task.Canceled {
		t.Fatalf("Job completion overrode the accepted cancellation: %+v", result)
	}
}
