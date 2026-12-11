//go:build integration

package integration

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/X1Kun/Mini-Computing-Platform/internal/kube"
	"github.com/X1Kun/Mini-Computing-Platform/internal/store"
	"github.com/X1Kun/Mini-Computing-Platform/internal/task"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/wait"
)

func TestCrossInstanceRecovery(t *testing.T) {
	binary := buildAPI(t)
	t.Run("same_key", func(t *testing.T) {
		testConcurrentSubmissions(t, binary, false)
	})
	t.Run("capacity", func(t *testing.T) {
		testConcurrentSubmissions(t, binary, true)
	})
	t.Run("submission_takeover", func(t *testing.T) {
		testProcessTakeover(t, binary, false)
	})
	t.Run("cancellation_takeover", func(t *testing.T) {
		testProcessTakeover(t, binary, true)
	})
}

func testConcurrentSubmissions(t *testing.T, binary string, capacity bool) {
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Minute)
	defer cancel()
	fixture := newKindFixture(t, ctx)
	path := filepath.Join(t.TempDir(), "tasks.db")
	contextName, kubeconfig := fixture.context, ""
	if integrationMode() == "informer" {
		contextName = "mini-ai-api"
		kubeconfig, _ = restrictedAccount(t, ctx, fixture, contextName, "")
	}
	a := startAPI(t, fixture, binary, path, "a", contextName, kubeconfig)
	b := startAPI(t, fixture, binary, path, "b", contextName, kubeconfig)
	waitForLiveAPIs(t, ctx, a, b)
	db := openIntegrationDB(t, ctx, path)
	apis := []*apiProcess{a, b}

	const originalKey = "Batch.Key"
	count := 2
	if capacity {
		count = 12
	}
	start := make(chan struct{})
	results := make(chan submissionResult, count)
	for i := range count {
		key := originalKey
		if capacity {
			key = fmt.Sprintf("gpu-%02d", i)
		}
		api := apis[i%len(apis)]
		name := "GPU integration"
		if !capacity && i == 0 {
			name = "  GPU integration  "
		}
		go func() {
			<-start
			results <- retrySubmission(ctx, api.url, key, name, 1)
		}()
	}
	close(start)
	accepted := make(map[string]task.Task)
	for range count {
		result := <-results
		if result.err != nil {
			t.Error(result.err)
			continue
		}
		accepted[result.task.ID] = result.task
		t.Logf("key=%s HTTP=%d task=%s", result.key, result.status, result.task.ID)
	}
	if t.Failed() {
		return
	}
	if capacity {
		if len(accepted) != count {
			t.Fatalf("expected %d distinct task IDs, got %d", count, len(accepted))
		}
		waitForGPUCapacity(t, ctx, fixture, apis, accepted)
		verifyTaskJobs(t, ctx, fixture, db, accepted)
		return
	}

	if len(accepted) != 1 {
		t.Fatalf("same key produced %d task IDs", len(accepted))
	}
	for id := range accepted {
		for _, api := range apis {
			waitForTask(t, ctx, api.url, id, func(row task.Task) bool { return row.Status == task.Running })
		}
	}
	verifyTaskJobs(t, ctx, fixture, db, accepted)
	for _, api := range apis {
		var rejection struct {
			Error struct{ Code string }
		}
		httpJSON(t, ctx, api.url, http.MethodPost, "/api/tasks", originalKey,
			`{"name":"GPU integration","gpu_count":2}`, &rejection, http.StatusConflict)
		if rejection.Error.Code != "IDEMPOTENCY_KEY_CONFLICT" {
			t.Fatalf("unexpected same-key conflict: %+v", rejection)
		}
	}
	distinct := retrySubmission(ctx, b.url, strings.ToLower(originalKey), "GPU integration", 1)
	if distinct.err != nil {
		t.Fatal(distinct.err)
	}
	if _, duplicate := accepted[distinct.task.ID]; duplicate {
		t.Fatalf("keys differing in case shared task %s", distinct.task.ID)
	}
	accepted[distinct.task.ID] = distinct.task
	waitForTask(t, ctx, b.url, distinct.task.ID, func(row task.Task) bool { return row.Status == task.Running })
	verifyTaskJobs(t, ctx, fixture, db, accepted)
}

type submissionResult struct {
	key    string
	status int
	task   task.Task
	err    error
}

func retrySubmission(ctx context.Context, url, key, name string, gpu int) submissionResult {
	result := submissionResult{key: key}
	body := fmt.Sprintf(`{"name":%q,"gpu_count":%d}`, name, gpu)
	var lastErr error
	err := wait.PollUntilContextTimeout(ctx, 700*time.Millisecond, 85*time.Second, true, func(ctx context.Context) (bool, error) {
		request, cancel := context.WithTimeout(ctx, 12*time.Second)
		defer cancel()
		status, content, err := requestJSON(request, url, http.MethodPost, "/api/tasks", key, body)
		result.status = status
		lastErr = err
		if err != nil {
			return false, nil
		}
		switch status {
		case http.StatusAccepted, http.StatusCreated, http.StatusOK:
			if err := json.Unmarshal(content, &result.task); err != nil {
				return false, err
			}
			if result.task.ID == "" {
				return false, fmt.Errorf("missing task ID: %s", content)
			}
			return true, nil
		case http.StatusServiceUnavailable:
			var body struct {
				Error struct{ Retryable bool }
			}
			if err := json.Unmarshal(content, &body); err == nil && body.Error.Retryable {
				lastErr = fmt.Errorf("HTTP %d: %s", status, content)
				return false, nil
			}
		}
		return false, fmt.Errorf("unexpected HTTP %d: %s", status, content)
	})
	if err != nil {
		result.err = fmt.Errorf("submit key %s to %s: %w (last request error: %v)", key, url, err, lastErr)
	}
	return result
}

func openIntegrationDB(t *testing.T, ctx context.Context, path string) *store.SQLite {
	t.Helper()
	db, err := store.Open(ctx, path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	return db
}

func verifyTaskJobs(t *testing.T, ctx context.Context, fixture kindFixture, db *store.SQLite, accepted map[string]task.Task) {
	t.Helper()
	rows, err := db.List(ctx, false)
	if err != nil {
		t.Fatal(err)
	}
	jobs, err := fixture.batch.Jobs(fixture.namespace).List(ctx, metav1.ListOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if len(rows) != len(accepted) || len(jobs.Items) != len(accepted) {
		t.Fatalf("expected %d tasks and Jobs, got %d tasks and %d Jobs", len(accepted), len(rows), len(jobs.Items))
	}
	byName := make(map[string]batchv1.Job, len(jobs.Items))
	for _, job := range jobs.Items {
		byName[job.Name] = job
	}
	for _, row := range rows {
		expected, found := accepted[row.ID]
		job := byName[row.JobName]
		if !found || row.Name != expected.Name || row.GPUCount != expected.GPUCount ||
			row.JobUID == "" || string(job.UID) != row.JobUID || job.Annotations[kube.TaskAnnotation] != row.ID {
			t.Fatalf("SQLite and Job do not match task %s: row=%+v Job name=%s UID=%s", row.ID, row, job.Name, job.UID)
		}
		t.Logf("task=%s Job=%s UID=%s", row.ID, row.JobName, row.JobUID)
	}
}

func waitForGPUCapacity(t *testing.T, ctx context.Context, fixture kindFixture, apis []*apiProcess, accepted map[string]task.Task) {
	t.Helper()
	var last string
	err := wait.PollUntilContextTimeout(ctx, 2*time.Second, 110*time.Second, true, func(ctx context.Context) (bool, error) {
		for _, api := range apis {
			overview, err := readOverview(ctx, api.url)
			running, queued := 0, 0
			for _, row := range overview.Tasks {
				if _, found := accepted[row.ID]; !found {
					return false, fmt.Errorf("unexpected task %s", row.ID)
				}
				switch {
				case row.Status == task.Running && row.Phase == "":
					running++
				case row.Status == task.Queued && row.Phase == "" && row.Node == "" && row.Reason == "Unschedulable":
					queued++
				}
			}
			a, b := allocation(overview, fixture.workers[0].Name), allocation(overview, fixture.workers[1].Name)
			if err != nil || overview.Cluster.State != "live" || running != 6 || queued != 6 || a != 4 || b != 2 {
				last = fmt.Sprintf("PID %d cluster=%s running=%d queued=%d A=%d B=%d err=%v", api.command.Process.Pid, overview.Cluster.State, running, queued, a, b, err)
				return false, nil
			}
		}
		pods, err := fixture.core.Pods(fixture.namespace).List(ctx, metav1.ListOptions{})
		if err != nil {
			last = err.Error()
			return false, nil
		}
		byNode := make(map[string]int)
		waiting := 0
		for i := range pods.Items {
			pod := &pods.Items[i]
			if pod.Spec.NodeName == "" && unschedulable(pod) {
				waiting++
			}
			if pod.Status.Phase == corev1.PodRunning && workerRunning(pod) {
				gpus := pod.Spec.Containers[0].Resources.Requests[gpuResource]
				byNode[pod.Spec.NodeName] += int(gpus.Value())
			}
		}
		last = fmt.Sprintf("Pod allocations=%v unschedulable=%d Pods=%d", byNode, waiting, len(pods.Items))
		return len(pods.Items) == 12 && waiting == 6 &&
			byNode[fixture.workers[0].Name] == 4 && byNode[fixture.workers[1].Name] == 2, nil
	})
	if err != nil {
		t.Fatalf("did not observe 6 running and 6 queued tasks on both APIs: %v (%s)", err, last)
	}
	t.Log("both APIs show 6 running and 6 queued, confirmed by Pods with A=4 and B=2")
}

func testProcessTakeover(t *testing.T, binary string, cancellation bool) {
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Minute)
	defer cancel()
	fixture := newKindFixture(t, ctx)
	path := filepath.Join(t.TempDir(), "tasks.db")
	verb := "create"
	if cancellation {
		verb = "patch"
	}
	pathA, _ := restrictedAccount(t, ctx, fixture, "api-a", verb)
	pathB, unblockB := restrictedAccount(t, ctx, fixture, "api-b", verb)
	a := startAPI(t, fixture, binary, path, "a", "api-a", pathA)
	b := startAPI(t, fixture, binary, path, "b", "api-b", pathB)
	waitForLiveAPIs(t, ctx, a, b)
	db := openIntegrationDB(t, ctx, path)

	const key = "takeover"
	result := retrySubmission(ctx, a.url, key, "Takeover", 4)
	if result.err != nil {
		t.Fatal(result.err)
	}
	var actionPath string
	var accepted task.Task
	jobs := fixture.batch.Jobs(fixture.namespace)
	if cancellation {
		waitForTask(t, ctx, a.url, result.task.ID, func(row task.Task) bool { return row.Status == task.Running })
		actionPath = "/api/tasks/" + result.task.ID + "/cancel"
		httpJSON(t, ctx, a.url, http.MethodPost, actionPath, "", "", &accepted, http.StatusAccepted)
	} else {
		if result.status != http.StatusAccepted {
			t.Fatalf("blocked submission returned HTTP %d, expected 202", result.status)
		}
		accepted = result.task
	}

	checkpoint, err := db.Get(ctx, result.task.ID)
	if err != nil || accepted.ID != checkpoint.ID {
		t.Fatalf("accepted response and SQLite checkpoint disagree: response=%+v row=%+v err=%v", accepted, checkpoint, err)
	}
	job, err := jobs.Get(ctx, checkpoint.JobName, metav1.GetOptions{})
	if cancellation {
		if err != nil || checkpoint.Phase != task.Canceling || checkpoint.CancelRequestedAt == nil ||
			accepted.CancelRequestedAt == nil || !checkpoint.CancelRequestedAt.Equal(*accepted.CancelRequestedAt) ||
			job.Spec.Suspend != nil && *job.Spec.Suspend || checkpoint.JobUID == "" || string(job.UID) != checkpoint.JobUID {
			t.Fatalf("expected durable cancellation with original Job still running: row=%+v Job=%+v err=%v", checkpoint, job, err)
		}
	} else if checkpoint.Phase != task.Submitting || checkpoint.JobUID != "" || !apierrors.IsNotFound(err) {
		t.Fatalf("expected durable submission with no Job: row=%+v Job=%+v err=%v", checkpoint, job, err)
	}
	waitForTask(t, ctx, b.url, checkpoint.ID, func(row task.Task) bool { return row.Phase == checkpoint.Phase })
	t.Logf("A PID=%d returned 202 for %s task=%s Job=%s UID=%s cancel_requested_at=%v",
		a.command.Process.Pid, checkpoint.Phase, checkpoint.ID, checkpoint.JobName, checkpoint.JobUID, checkpoint.CancelRequestedAt)
	if err := a.kill(); err != nil {
		t.Fatal(err)
	}
	waitForLiveAPIs(t, ctx, b)
	if err := unblockB(ctx); err != nil {
		t.Fatalf("restore Job %s for B: %v", verb, err)
	}

	if cancellation {
		verifyCancellationTakeover(t, ctx, fixture, db, b.url, actionPath, checkpoint)
	} else {
		waitForTask(t, ctx, b.url, checkpoint.ID, func(row task.Task) bool { return row.Status == task.Running })
		replay := retrySubmission(ctx, b.url, key, checkpoint.Name, checkpoint.GPUCount)
		if replay.err != nil || replay.status != http.StatusOK || replay.task.ID != checkpoint.ID {
			t.Fatalf("B replay did not return the original task: %+v", replay)
		}
		verifyTaskJobs(t, ctx, fixture, db, map[string]task.Task{checkpoint.ID: checkpoint})
		row, err := db.Get(ctx, checkpoint.ID)
		if err != nil || row.JobName != checkpoint.JobName {
			t.Fatalf("B did not use the original Job name: row=%+v err=%v", row, err)
		}
	}
	waitForLiveAPIs(t, ctx, b)
	t.Logf("B PID=%d resumed %s for %s and returned 200 on replay", b.command.Process.Pid, checkpoint.Phase, checkpoint.ID)
}

func verifyCancellationTakeover(t *testing.T, ctx context.Context, fixture kindFixture, db *store.SQLite, baseURL, actionPath string, checkpoint task.Task) {
	t.Helper()
	canceled := waitForTask(t, ctx, baseURL, checkpoint.ID, func(row task.Task) bool { return row.Status == task.Canceled })
	verifyTaskJobs(t, ctx, fixture, db, map[string]task.Task{checkpoint.ID: checkpoint})
	row, err := db.Get(ctx, checkpoint.ID)
	if err != nil || row.JobUID != checkpoint.JobUID || row.JobName != checkpoint.JobName ||
		row.CancelRequestedAt == nil || !row.CancelRequestedAt.Equal(*checkpoint.CancelRequestedAt) ||
		row.FinishedAt == nil || canceled.FinishedAt == nil || !row.FinishedAt.Equal(*canceled.FinishedAt) {
		t.Fatalf("B changed the cancellation identity or timestamps: row=%+v err=%v", row, err)
	}
	job, err := fixture.batch.Jobs(fixture.namespace).Get(ctx, row.JobName, metav1.GetOptions{})
	if err != nil || job.Spec.Suspend == nil || !*job.Spec.Suspend {
		t.Fatalf("B did not suspend the original Job: Job=%+v err=%v", job, err)
	}
	suspended := false
	for _, condition := range job.Status.Conditions {
		if condition.Type == batchv1.JobSuspended && condition.Status == corev1.ConditionTrue {
			suspended = true
		}
	}
	if !suspended {
		t.Fatalf("controller did not confirm the suspension: %+v", job.Status.Conditions)
	}
	pods, err := fixture.core.Pods(fixture.namespace).List(ctx, metav1.ListOptions{})
	if err != nil {
		t.Fatal(err)
	}
	for i := range pods.Items {
		pod := &pods.Items[i]
		owner := metav1.GetControllerOf(pod)
		if owner != nil && owner.UID == job.UID && pod.Status.Phase != corev1.PodSucceeded && pod.Status.Phase != corev1.PodFailed {
			t.Fatalf("Job was archived before owned Pod %s stopped", pod.Name)
		}
	}
	var repeat task.Task
	httpJSON(t, ctx, baseURL, http.MethodPost, actionPath, "", "", &repeat, http.StatusOK)
	if repeat.ID != row.ID || repeat.Status != task.Canceled || repeat.FinishedAt == nil || !repeat.FinishedAt.Equal(*row.FinishedAt) ||
		repeat.CancelRequestedAt == nil || !repeat.CancelRequestedAt.Equal(*row.CancelRequestedAt) {
		t.Fatalf("repeated cancellation changed the result: %+v", repeat)
	}
}
