package task_test

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/X1Kun/Mini-Computing-Platform/internal/httpapi"
	"github.com/X1Kun/Mini-Computing-Platform/internal/store"
	"github.com/X1Kun/Mini-Computing-Platform/internal/task"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/runtime/schema"
)

const namespace = "mini-ai-tasks"

var workers = []task.Worker{
	{Label: "node-a", Name: "worker-a", Capacity: 4},
	{Label: "node-b", Name: "worker-b", Capacity: 2},
}

var errUnreachable = errors.New("test API server unavailable")

type fakeCluster struct {
	mu             sync.Mutex
	uid            string
	namespaceReads int
	unavailable    bool
	createError    error
	loseCreateAck  bool
	createCalls    int
	beforeCreate   func(task.Task)
	beforeReserve  func(task.Task)
	beforeSuspend  func(task.Job) error
	suspendCalls   int
	waitForSuspend bool
	onSignal       func(string) error
	signals        []string
	jobs           map[string]task.Job
	pods           []task.Pod
	podsError      error
	podLists       []string
	beforeGetJob   func()
	beforePods     func()
}

func newCluster() *fakeCluster {
	return &fakeCluster{uid: "namespace-1", jobs: make(map[string]task.Job)}
}

func (f *fakeCluster) NamespaceUID(context.Context) (string, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.namespaceReads++
	if f.unavailable {
		return "", errUnreachable
	}
	return f.uid, nil
}

func (f *fakeCluster) Nodes(context.Context) ([]task.Node, error) {
	return []task.Node{
		{Name: "worker-a", Allocatable: 4, Available: true},
		{Name: "worker-b", Allocatable: 2, Available: true},
	}, nil
}

func (f *fakeCluster) GetJob(_ context.Context, name string) (task.Job, error) {
	if f.beforeGetJob != nil {
		f.beforeGetJob()
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	job, ok := f.jobs[name]
	if !ok {
		return task.Job{}, task.ErrJobNotFound
	}
	return job, nil
}

func (f *fakeCluster) CreateJob(_ context.Context, input task.Task) (task.Job, error) {
	if f.beforeCreate != nil {
		f.beforeCreate(input)
	}
	return f.createJob(input, false)
}

func (f *fakeCluster) CreateSuspendedJob(_ context.Context, input task.Task) (task.Job, error) {
	if f.beforeReserve != nil {
		f.beforeReserve(input)
	}
	return f.createJob(input, true)
}

func (f *fakeCluster) createJob(input task.Task, suspended bool) (task.Job, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.createCalls++
	if f.createError != nil {
		return task.Job{}, f.createError
	}
	if _, exists := f.jobs[input.JobName]; exists {
		return task.Job{}, task.ErrJobAlreadyExists
	}
	job := task.Job{
		Name: input.JobName, UID: fmt.Sprintf("job-uid-%d", f.createCalls), TaskID: input.ID,
		ResourceVersion: "1", SuspendRequested: suspended, Suspended: suspended && !f.waitForSuspend,
	}
	f.jobs[job.Name] = job
	if f.loseCreateAck {
		return task.Job{}, context.DeadlineExceeded
	}
	return job, nil
}

func (f *fakeCluster) SuspendJob(_ context.Context, observed task.Job) (task.Job, error) {
	f.mu.Lock()
	f.suspendCalls++
	f.mu.Unlock()
	if f.beforeSuspend != nil {
		if err := f.beforeSuspend(observed); err != nil {
			return task.Job{}, err
		}
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	job := f.jobs[observed.Name]
	if job.UID != observed.UID || job.ResourceVersion != observed.ResourceVersion {
		return task.Job{}, task.ErrJobChanged
	}
	job.SuspendRequested, job.Suspended = true, !f.waitForSuspend
	f.jobs[job.Name] = job
	return job, nil
}

func (f *fakeCluster) SignalCompletion(_ context.Context, podName string) error {
	f.mu.Lock()
	f.signals = append(f.signals, podName)
	f.mu.Unlock()
	if f.onSignal != nil {
		return f.onSignal(podName)
	}
	return nil
}

func (f *fakeCluster) Pods(_ context.Context, uid string) ([]task.Pod, error) {
	if f.beforePods != nil {
		f.beforePods()
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	f.podLists = append(f.podLists, uid)
	if f.podsError != nil {
		return nil, f.podsError
	}
	var pods []task.Pod
	for _, p := range f.pods {
		if uid == "" || p.JobUID == uid {
			pods = append(pods, p)
		}
	}
	return pods, nil
}

func open(t *testing.T, path string) *store.SQLite {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	db, err := store.Open(ctx, path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	return db
}

func manager(db task.Store, cluster task.Cluster) *task.Manager {
	return task.NewManager(db, cluster, namespace, workers, 60)
}

func request(t *testing.T, handler http.Handler, key, body string, wantCode int) *httptest.ResponseRecorder {
	t.Helper()
	req := httptest.NewRequest("POST", "/api/tasks", bytes.NewBufferString(body))
	if key != "" {
		req.Header.Set("Idempotency-Key", key)
	}
	response := httptest.NewRecorder()
	handler.ServeHTTP(response, req)
	if response.Code != wantCode {
		t.Fatalf("POST got %d, want %d: %s", response.Code, wantCode, response.Body)
	}
	return response
}

func responseTask(t *testing.T, handler http.Handler, key, body string, wantCode int) task.Task {
	t.Helper()
	response := request(t, handler, key, body, wantCode)
	var result task.Task
	if err := json.Unmarshal(response.Body.Bytes(), &result); err != nil || result.ID == "" {
		t.Fatalf("invalid task response %s: %v", response.Body, err)
	}
	return result
}

func responseError(t *testing.T, handler http.Handler, key, body string, wantStatus int, wantCode string, retryable bool) {
	t.Helper()
	response := request(t, handler, key, body, wantStatus)
	var result struct {
		Error struct {
			Code      string `json:"code"`
			Retryable bool   `json:"retryable"`
		} `json:"error"`
	}
	if err := json.Unmarshal(response.Body.Bytes(), &result); err != nil ||
		result.Error.Code != wantCode || result.Error.Retryable != retryable {
		t.Fatalf("unexpected error response %s: %v", response.Body, err)
	}
}

const payload = `{"name":"Render  A","gpu_count":4}`

func TestHTTPSubmissionAndIdempotency(t *testing.T) {
	db := open(t, filepath.Join(t.TempDir(), "tasks.db"))
	cluster := newCluster()
	cluster.beforeCreate = func(input task.Task) {
		saved, err := db.Get(context.Background(), input.ID)
		if err != nil || saved.Status != task.Queued || saved.Phase != task.Submitting || !saved.CreateAttempted {
			t.Fatalf("Create called before durable acceptance and attempt: %+v, %v", saved, err)
		}
	}
	handler := httpapi.New(manager(db, cluster))
	first := responseTask(t, handler, "Render.A", `{"name":"  Render  A\t","gpu_count":4}`, 201)
	if first.Name != "Render  A" || first.Status != task.Queued || first.Phase != "" {
		t.Fatalf("unexpected initial result: %+v", first)
	}
	replayed := responseTask(t, handler, "Render.A", payload, 200)
	if replayed.ID != first.ID {
		t.Fatalf("replay changed the task: %s -> %s", first.ID, replayed.ID)
	}
	responseError(t, handler, "Render.A", `{"name":"Render A","gpu_count":4}`, 409, "IDEMPOTENCY_KEY_CONFLICT", false)
	responseError(t, handler, "Render.A", `{"name":"render  A","gpu_count":4}`, 409, "IDEMPOTENCY_KEY_CONFLICT", false)
	responseError(t, handler, "Render.A", `{"name":"Render  A","gpu_count":2}`, 409, "IDEMPOTENCY_KEY_CONFLICT", false)
	other := responseTask(t, handler, "render.a", payload, 201)
	if other.ID == first.ID {
		t.Fatal("keys differing in case shared a task")
	}
	for _, invalid := range []struct{ key, body string }{
		{"", payload}, {"name with space", payload}, {"密钥", payload},
		{"bad", `{"name":"  ","gpu_count":1}`}, {"bad", `{"name":"A","gpu_count":0}`},
		{"bad", `{"name":"A","gpu_count":-1}`}, {"bad", `{"name":"A","gpu_count":1.5}`},
		{"bad", `{"name":"A","gpu_count":null}`}, {"bad", payload + "{}"},
	} {
		responseError(t, handler, invalid.key, invalid.body, 400, "INVALID_INPUT", false)
	}
	tasks, err := db.List(context.Background(), false)
	if err != nil || len(tasks) != 2 || cluster.createCalls != 2 || len(cluster.jobs) != 2 {
		t.Fatalf("wanted two records and two Jobs, got tasks=%d creates=%d jobs=%d error=%v",
			len(tasks), cluster.createCalls, len(cluster.jobs), err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	responseError(t, handler, "database-down", payload, 503, "ACCEPTANCE_UNKNOWN", true)
	if cluster.createCalls != 2 {
		t.Fatal("unavailable database allowed a Job creation")
	}
}

func TestSubmissionOverSingleNodeCapacityIsArchivedWithoutJob(t *testing.T) {
	ctx := context.Background()
	db := open(t, filepath.Join(t.TempDir(), "tasks.db"))
	cluster := newCluster()
	m := manager(db, cluster)
	handler := httpapi.New(m)
	const overCapacity = `{"name":"Render  A","gpu_count":6}`
	const reason = "GPU_REQUEST_EXCEEDS_CAPACITY"

	first := responseTask(t, handler, "six-gpus", overCapacity, 201)
	if first.Status != task.Failed || first.Phase != "" || first.Reason != reason ||
		first.GPUCount != 6 || first.FinishedAt == nil || first.Message == "" {
		t.Fatalf("expected a terminal task with a capacity explanation: %+v", first)
	}
	replayed := responseTask(t, handler, "six-gpus", overCapacity, 200)
	if replayed.ID != first.ID || replayed.Reason != first.Reason || replayed.Message != first.Message {
		t.Fatalf("expected the original archived record on replay: %+v", replayed)
	}
	responseError(t, handler, "six-gpus", payload, 409, "IDEMPOTENCY_KEY_CONFLICT", false)

	snapshot := overview(t, m)
	if len(snapshot.Tasks) != 1 || snapshot.Tasks[0].ID != first.ID ||
		snapshot.Tasks[0].Reason != reason || snapshot.Tasks[0].FinishedAt == nil {
		t.Fatalf("overview did not retain the archived request: %+v", snapshot.Tasks)
	}
	pending, err := db.List(ctx, true)
	if err != nil || len(pending) != 0 || cluster.createCalls != 0 {
		t.Fatalf("expected no pending work or Job creation, pending=%+v creates=%d error=%v", pending, cluster.createCalls, err)
	}
}

type failUpdate struct {
	task.Store
	afterCreate bool
}

func (f failUpdate) Update(ctx context.Context, candidate task.Task) (bool, error) {
	if !f.afterCreate || candidate.JobUID != "" {
		return false, io.ErrUnexpectedEOF
	}
	return f.Store.Update(ctx, candidate)
}

type failAcceptanceAcknowledgement struct{ task.Store }

func (f failAcceptanceAcknowledgement) Accept(ctx context.Context, input task.Submission, candidate task.Task, gate error) (task.Task, bool, error) {
	saved, created, err := f.Store.Accept(ctx, input, candidate, gate)
	if err == nil && created {
		return task.Task{}, false, io.ErrUnexpectedEOF
	}
	return saved, created, err
}

func TestReplayAfterUnknownSQLiteAcceptance(t *testing.T) {
	db := open(t, filepath.Join(t.TempDir(), "tasks.db"))
	cluster := newCluster()
	handler := httpapi.New(manager(failAcceptanceAcknowledgement{Store: db}, cluster))
	responseError(t, handler, "unknown-acceptance", payload, 503, "ACCEPTANCE_UNKNOWN", true)
	persisted, err := db.List(context.Background(), false)
	if err != nil || len(persisted) != 1 || len(cluster.jobs) != 0 {
		t.Fatalf("unexpected state after lost SQLite acknowledgement: %+v, Jobs=%d, error=%v", persisted, len(cluster.jobs), err)
	}
	replayed := responseTask(t, handler, "unknown-acceptance", payload, 202)
	if replayed.ID != persisted[0].ID {
		t.Fatalf("replay changed persisted task ID %s to %s", persisted[0].ID, replayed.ID)
	}
	run(t, manager(db, cluster))
	waitTask(t, db, replayed.ID, func(t task.Task) bool { return t.JobUID != "" })
}

func TestSecondManagerRecoversAcrossSQLiteAndJobCommits(t *testing.T) {
	for _, scenario := range []struct {
		name        string
		afterCreate bool
	}{
		{"after SQLite acceptance", false},
		{"after Job creation before confirmation", true},
	} {
		t.Run(scenario.name, func(t *testing.T) {
			ctx := context.Background()
			path := filepath.Join(t.TempDir(), "tasks.db")
			db := open(t, path)
			cluster := newCluster()
			handler := httpapi.New(manager(failUpdate{Store: db, afterCreate: scenario.afterCreate}, cluster))
			first := responseTask(t, handler, "recovery", payload, 202)
			if first.Phase != task.Submitting {
				t.Fatalf("first request was not pending: %+v", first)
			}
			firstUID := cluster.jobs["task-"+first.ID].UID
			if (firstUID != "") != scenario.afterCreate {
				t.Fatalf("incorrect injected failure point, preceding Job UID=%q", firstUID)
			}
			row, err := db.Get(ctx, first.ID)
			if err != nil || row.Phase != task.Submitting || row.JobUID != "" || row.CreateAttempted != scenario.afterCreate {
				t.Fatalf("unexpected durable checkpoint: %+v, err=%v", row, err)
			}

			secondDB := open(t, path)
			second := manager(secondDB, cluster)
			stop := run(t, second)
			confirmed := waitTask(t, secondDB, first.ID, func(t task.Task) bool { return t.JobUID != "" })
			if firstUID != "" && confirmed.JobUID != firstUID {
				t.Fatalf("restart replaced Job %s with %s", firstUID, confirmed.JobUID)
			}
			if replay := responseTask(t, httpapi.New(second), "recovery", payload, 200); replay.ID != first.ID {
				t.Fatalf("restart changed id: %s", replay.ID)
			}

			finish := time.Now().UTC().Truncate(time.Millisecond)
			cluster.mu.Lock()
			job := cluster.jobs[confirmed.JobName]
			job.Status, job.FinishedAt = task.Completed, &finish
			cluster.jobs[job.Name] = job
			cluster.mu.Unlock()
			archived := waitTask(t, secondDB, first.ID, func(t task.Task) bool { return t.Status == task.Completed })
			if !archived.FinishedAt.Equal(finish) {
				t.Fatalf("archive lost completion time: %+v", archived)
			}
			stop()
			if err := secondDB.Close(); err != nil {
				t.Fatal(err)
			}
			reopened := open(t, path)
			history := responseTask(t, httpapi.New(manager(reopened, cluster)), "recovery", payload, 200)
			if history.ID != first.ID || history.Status != task.Completed || cluster.createCalls != 1 || len(cluster.jobs) != 1 {
				t.Fatalf("restart did not preserve history or exactly one Job: %+v", history)
			}
		})
	}
}

func TestClusterOutageMismatchAndConfirmedJobMissing(t *testing.T) {
	path := filepath.Join(t.TempDir(), "tasks.db")
	db := open(t, path)
	cluster := newCluster()
	cluster.unavailable = true
	m := manager(db, cluster)
	handler := httpapi.New(m)
	responseError(t, handler, "first", payload, 503, "CLUSTER_NOT_VERIFIED", true)
	if overview(t, m).Cluster.State != "unknown" {
		t.Fatal("cluster snapshot should be unknown before the first good observation")
	}
	cluster.unavailable = false
	first := responseTask(t, handler, "first", payload, 201)
	stop := run(t, m)
	wait(t, func() bool { return overview(t, m).Cluster.State == "live" })

	cluster.mu.Lock()
	cluster.unavailable = true
	cluster.mu.Unlock()
	second := responseTask(t, handler, "outage", payload, 202)
	wait(t, func() bool { return overview(t, m).Cluster.State == "stale" })
	duringOutage := overview(t, m)
	if len(duringOutage.Tasks) != 2 || duringOutage.Cluster.ObservedAt == nil {
		t.Fatalf("outage lost history or timestamp: %+v", duringOutage)
	}
	freshProcess := manager(open(t, path), cluster)
	if got := overview(t, freshProcess); got.Cluster.State != "unknown" || len(got.Tasks) != 2 {
		t.Fatalf("fresh process should read history with unknown cluster snapshot: %+v", got)
	}
	if replay := responseTask(t, httpapi.New(freshProcess), "outage", payload, 202); replay.ID != second.ID {
		t.Fatalf("pending submission replay changed ID: %+v", replay)
	}

	cluster.mu.Lock()
	cluster.unavailable, cluster.uid = false, "replacement"
	cluster.mu.Unlock()
	responseError(t, handler, "wrong-cluster", payload, 409, "CLUSTER_MISMATCH", false)
	if replay := responseTask(t, handler, "first", payload, 200); replay.ID != first.ID {
		t.Fatal("original task could not be replayed during mismatch")
	}
	stop()
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	cluster.mu.Lock()
	cluster.unavailable = true
	cluster.mu.Unlock()
	db = open(t, path)
	m = manager(db, cluster)
	handler = httpapi.New(m)
	responseError(t, handler, "new-after-restart", payload, 409, "CLUSTER_MISMATCH", false)
	if replay := responseTask(t, handler, "outage", payload, 202); replay.ID != second.ID {
		t.Fatal("pending task could not be replayed during the outage after restart")
	}
	if history := overview(t, m).Tasks; len(history) != 2 {
		t.Fatalf("expected only the two original tasks after restart, got %d", len(history))
	}
	cluster.mu.Lock()
	if _, created := cluster.jobs["task-"+second.ID]; created {
		cluster.mu.Unlock()
		t.Fatal("created Job in the wrong namespace")
	}
	cluster.unavailable, cluster.uid = false, "namespace-1"
	cluster.mu.Unlock()
	run(t, m)
	waitTask(t, db, second.ID, func(t task.Task) bool { return t.JobUID != "" })
	binding, err := db.Binding(context.Background())
	if err != nil || binding.Mismatch || binding.UID != "namespace-1" {
		t.Fatalf("original namespace verification did not clear the block: %+v, %v", binding, err)
	}

	cluster.mu.Lock()
	delete(cluster.jobs, "task-"+first.ID)
	cluster.mu.Unlock()
	missing := waitTask(t, db, first.ID, func(t task.Task) bool { return t.Reason == "JOB_MISSING" })
	if missing.JobUID == "" || missing.Status.Terminal() {
		t.Fatalf("manager lost confirmed task identity: %+v", missing)
	}
	cluster.mu.Lock()
	if _, recreated := cluster.jobs[missing.JobName]; recreated || cluster.createCalls != 2 {
		cluster.mu.Unlock()
		t.Fatal("manager tried to replace a previously confirmed Job")
	}
	cluster.jobs[missing.JobName] = task.Job{Name: missing.JobName, UID: "replacement-job", TaskID: missing.ID}
	cluster.mu.Unlock()
	conflict := waitTask(t, db, first.ID, func(t task.Task) bool { return t.Reason == "JOB_NAME_CONFLICT" })
	if conflict.JobUID != missing.JobUID {
		t.Fatal("manager adopted a same-name Job with a different UID")
	}
}

func TestTemporaryJobQuotaDenialKeepsOriginalTaskPending(t *testing.T) {
	db := open(t, filepath.Join(t.TempDir(), "tasks.db"))
	cluster := newCluster()
	cluster.createError = apierrors.NewForbidden(schema.GroupResource{Group: "batch", Resource: "jobs"},
		"tasks", errors.New("exceeded quota: count/jobs.batch"))
	m := manager(db, cluster)
	handler := httpapi.New(m)
	pending := responseTask(t, handler, "quota", payload, 202)
	if pending.Status != task.Queued || pending.Phase != task.Submitting {
		t.Fatalf("quota failure should keep the task pending: %+v", pending)
	}
	cluster.createError = nil
	run(t, m)
	waitTask(t, db, pending.ID, func(t task.Task) bool { return t.JobUID != "" })
	replay := responseTask(t, handler, "quota", payload, 200)
	cluster.mu.Lock()
	defer cluster.mu.Unlock()
	if replay.ID != pending.ID || len(cluster.jobs) != 1 || cluster.createCalls != 2 {
		t.Fatalf("expected one Job for the original task after quota recovered: %+v, Jobs=%d, attempts=%d",
			replay, len(cluster.jobs), cluster.createCalls)
	}
}

func TestSubmissionWriteContentionReturns503WithinRequestBudget(t *testing.T) {
	path := filepath.Join(t.TempDir(), "tasks.db")
	db := open(t, path)
	if _, err := db.Bind(context.Background(), task.Binding{Namespace: namespace, UID: "namespace-1"}); err != nil {
		t.Fatal(err)
	}
	lockDB, err := sql.Open("sqlite3", path+"?_txlock=immediate")
	if err != nil {
		t.Fatal(err)
	}
	defer lockDB.Close()
	lock, err := lockDB.Begin()
	if err != nil {
		t.Fatal(err)
	}
	defer lock.Rollback()

	ctx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
	defer cancel()
	req := httptest.NewRequest("POST", "/api/tasks", bytes.NewBufferString(payload)).WithContext(ctx)
	req.Header.Set("Idempotency-Key", "locked")
	response := httptest.NewRecorder()
	cluster := newCluster()
	started := time.Now()
	httpapi.New(manager(db, cluster)).ServeHTTP(response, req)
	elapsed := time.Since(started)
	if response.Code != 503 || !bytes.Contains(response.Body.Bytes(), []byte(`"retryable":true`)) ||
		!bytes.Contains(response.Body.Bytes(), []byte(`"code":"ACCEPTANCE_UNKNOWN"`)) || elapsed >= 2*time.Second {
		t.Fatalf("contended submission took %s and returned %d: %s", elapsed, response.Code, response.Body)
	}
	if cluster.createCalls != 0 {
		t.Fatal("attempted to create a Job before SQLite acceptance")
	}
}

func TestUncertainCreateAndDefinitiveRejection(t *testing.T) {
	db := open(t, filepath.Join(t.TempDir(), "tasks.db"))
	cluster := newCluster()
	handler := httpapi.New(manager(db, cluster))
	cluster.loseCreateAck = true
	lost := responseTask(t, handler, "lost-ack", payload, 201)
	saved, err := db.Get(context.Background(), lost.ID)
	if err != nil || saved.JobUID == "" || cluster.createCalls != 1 {
		t.Fatalf("lost acknowledgment was not reconciled: %+v %v", saved, err)
	}
	cluster.loseCreateAck = false
	cluster.createError = task.ErrJobRejected
	rejected := responseTask(t, handler, "permanent", payload, 201)
	if rejected.Status != task.Failed || rejected.Reason != "JOB_REJECTED" || rejected.FinishedAt == nil {
		t.Fatalf("definitive first rejection was not archived: %+v", rejected)
	}
	cluster.createError = context.DeadlineExceeded
	pending := responseTask(t, handler, "uncertain", payload, 202)
	cluster.createError = task.ErrJobRejected
	run(t, manager(db, cluster))
	wait(t, func() bool {
		cluster.mu.Lock()
		defer cluster.mu.Unlock()
		return cluster.createCalls >= 4
	})
	current, err := db.Get(context.Background(), pending.ID)
	if err != nil || current.Status != task.Queued || current.Phase != task.Submitting {
		t.Fatalf("later rejection archived a task whose earlier Create was uncertain: %+v %v", current, err)
	}
}

func TestOverviewReportsStatusAndBoundNonterminalGPUUsage(t *testing.T) {
	db := open(t, filepath.Join(t.TempDir(), "tasks.db"))
	cluster := newCluster()
	m := manager(db, cluster)
	h := httpapi.New(m)
	first := responseTask(t, h, "one", payload, 201)
	second := responseTask(t, h, "two", `{"name":"Second","gpu_count":2}`, 201)
	a, b := cluster.jobs["task-"+first.ID], cluster.jobs["task-"+second.ID]
	cluster.pods = []task.Pod{
		{JobUID: a.UID, Node: "worker-a", GPUCount: 4, Reason: "ContainerCreating"},
		{JobUID: b.UID, Node: "worker-b", GPUCount: 2, WorkerRunning: true, Terminating: true},
		{JobUID: a.UID, Node: "worker-a", GPUCount: 4, Terminal: true},
		{JobUID: "other", Node: "worker-a", GPUCount: 4},
	}
	cluster.podLists, cluster.namespaceReads = nil, 0
	stop := runWithInterval(t, m, time.Hour)
	waitTask(t, db, first.ID, func(t task.Task) bool { return t.Phase == task.Starting })
	waitTask(t, db, second.ID, func(t task.Task) bool { return t.Status == task.Running && t.Reason == "POD_TERMINATING" })
	wait(t, func() bool { return overview(t, m).Cluster.State == "live" })
	stop()
	if !slices.Equal(cluster.podLists, []string{""}) || cluster.namespaceReads != 1 {
		t.Fatalf("expected one namespace verification and one shared Pod list, got namespaces=%d lists=%q",
			cluster.namespaceReads, cluster.podLists)
	}
	nodes := overview(t, m).Cluster.Nodes
	if *nodes[0].Allocated != 4 || *nodes[1].Allocated != 2 {
		t.Fatalf("incorrect allocation: %d, %d", *nodes[0].Allocated, *nodes[1].Allocated)
	}

	cluster.mu.Lock()
	cluster.pods[0].WorkerRunning = true
	cluster.mu.Unlock()
	run(t, m)
	waitTask(t, db, first.ID, func(t task.Task) bool { return t.Status == task.Running })

	cluster.mu.Lock()
	exitCode := 2
	cluster.pods[0].Terminal, cluster.pods[0].WorkerRunning, cluster.pods[0].ExitCode = true, false, &exitCode
	cluster.mu.Unlock()
	finishing := waitTask(t, db, first.ID, func(t task.Task) bool { return t.Phase == task.Finishing })
	if finishing.Status != task.Running || finishing.FinishedAt != nil || finishing.ExitCode == nil {
		t.Fatalf("task returned to the queue or archived before the Job condition: %+v", finishing)
	}
	wait(t, func() bool { return *overview(t, m).Cluster.Nodes[0].Allocated == 0 })
	cluster.mu.Lock()
	cluster.pods = []task.Pod{cluster.pods[1], cluster.pods[3]}
	cluster.mu.Unlock()
	afterRemoval := waitTask(t, db, first.ID, func(t task.Task) bool { return t.Version > finishing.Version })
	if afterRemoval.Phase != task.Finishing || afterRemoval.Status != task.Running {
		t.Fatalf("task reverted after its Pod disappeared: %+v", afterRemoval)
	}

	cluster.mu.Lock()
	job := cluster.jobs[a.Name]
	job.Status, job.Reason = task.Failed, "BackoffLimitExceeded"
	cluster.jobs[a.Name] = job
	cluster.mu.Unlock()
	failed := waitTask(t, db, first.ID, func(t task.Task) bool { return t.Status == task.Failed })
	if failed.Phase != "" || failed.Reason != job.Reason || failed.FinishedAt == nil ||
		failed.ExitCode == nil || *failed.ExitCode != exitCode {
		t.Fatalf("archive did not retain the Job outcome and worker exit code: %+v", failed)
	}
}

func overview(t *testing.T, m *task.Manager) task.Overview {
	t.Helper()
	result, err := m.Overview(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	return result
}

func run(t *testing.T, m *task.Manager) func() {
	t.Helper()
	return runWithInterval(t, m, 150*time.Millisecond)
}

func runWithInterval(t *testing.T, m *task.Manager, interval time.Duration) func() {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		m.Run(ctx, interval)
	}()
	stop := func() { cancel(); <-done }
	t.Cleanup(stop)
	return stop
}

func waitTask(t *testing.T, db *store.SQLite, id string, predicate func(task.Task) bool) task.Task {
	t.Helper()
	var current task.Task
	wait(t, func() bool {
		var err error
		current, err = db.Get(context.Background(), id)
		if err != nil {
			t.Fatal(err)
		}
		return predicate(current)
	})
	return current
}

func wait(t *testing.T, predicate func() bool) {
	t.Helper()
	deadline := time.Now().Add(20 * time.Second)
	for time.Now().Before(deadline) {
		if predicate() {
			return
		}
		time.Sleep(50 * time.Millisecond)
	}
	t.Fatal("condition was never observed")
}
