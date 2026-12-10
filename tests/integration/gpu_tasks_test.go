//go:build integration

package integration

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"github.com/X1Kun/Mini-Computing-Platform/internal/httpapi"
	"github.com/X1Kun/Mini-Computing-Platform/internal/kube"
	"github.com/X1Kun/Mini-Computing-Platform/internal/store"
	"github.com/X1Kun/Mini-Computing-Platform/internal/task"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/wait"
	batchclient "k8s.io/client-go/kubernetes/typed/batch/v1"
	coreclient "k8s.io/client-go/kubernetes/typed/core/v1"
	"k8s.io/client-go/tools/clientcmd"
)

const gpuResource = corev1.ResourceName("demo.example.com/gpu")

func TestGPUQueueThroughAPI(t *testing.T) {
	for _, scenario := range []struct {
		name, action string
		final        task.Status
	}{
		{name: "natural_completion", final: task.Completed},
		{name: "early_completion", action: "complete", final: task.Completed},
		{name: "cancellation", action: "cancel", final: task.Canceled},
	} {
		t.Run(scenario.name, func(t *testing.T) {
			testGPUHandoff(t, scenario.action, scenario.final)
		})
	}
}

func testGPUHandoff(t *testing.T, action string, final task.Status) {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()
	contextName := os.Getenv("MINI_AI_TEST_CONTEXT")
	if contextName == "" {
		contextName = "kind-mini-ai"
	}
	config, err := clientcmd.NewNonInteractiveDeferredLoadingClientConfig(
		clientcmd.NewDefaultClientConfigLoadingRules(), &clientcmd.ConfigOverrides{CurrentContext: contextName}).ClientConfig()
	if err != nil {
		t.Fatal(err)
	}
	core, err := coreclient.NewForConfig(config)
	if err != nil {
		t.Fatal(err)
	}
	batch, err := batchclient.NewForConfig(config)
	if err != nil {
		t.Fatal(err)
	}
	workers := findWorkers(t, ctx, core)
	assertIdle(t, ctx, core)
	ns, err := core.Namespaces().Create(ctx, &corev1.Namespace{
		ObjectMeta: metav1.ObjectMeta{GenerateName: "mini-ai-app-test-"},
	}, metav1.CreateOptions{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		cleanup, cancel := context.WithTimeout(context.Background(), 45*time.Second)
		defer cancel()
		uid := ns.UID
		err := core.Namespaces().Delete(cleanup, ns.Name, metav1.DeleteOptions{
			Preconditions: &metav1.Preconditions{UID: &uid},
		})
		if err != nil && !apierrors.IsNotFound(err) {
			t.Errorf("remove test namespace %s: %v", ns.Name, err)
			return
		}
		if err := wait.PollUntilContextCancel(cleanup, time.Second, true, func(ctx context.Context) (bool, error) {
			_, err := core.Namespaces().Get(ctx, ns.Name, metav1.GetOptions{})
			if apierrors.IsNotFound(err) {
				return true, nil
			}
			return false, err
		}); err != nil {
			t.Errorf("wait for test namespace %s to be removed: %v", ns.Name, err)
		}
	})
	path := filepath.Join(t.TempDir(), "tasks.db")
	jobTemplate := filepath.Join("..", "..", "config", "kind", "gpu-job.yaml")
	duration := 55
	if action != "" {
		duration = 180
		contextName = useRestrictedAccount(t, ctx, config, core, ns.Name, workers)
	}
	cluster, err := kube.New(kube.Config{
		Context: contextName, Namespace: ns.Name, WorkerNodes: []string{workers[0].Name, workers[1].Name},
		GPUResource: string(gpuResource), TemplatePath: jobTemplate,
	})
	if err != nil {
		t.Fatal(err)
	}
	db, err := store.Open(ctx, path)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	server, stop := serve(ctx, task.NewManager(db, cluster, ns.Name, workers, duration))
	defer stop()

	a := submit(t, ctx, server, "four", 4, http.StatusCreated, http.StatusAccepted)
	aRunning := waitForTask(t, ctx, server, a.ID, func(t task.Task) bool {
		return t.Status == task.Running && t.Node == workers[0].Name && t.StartedAt != nil
	})
	t.Logf("4-GPU task %s running on %s", a.ID, aRunning.Node)

	// The same API uses one duration for all tasks. Stagger start times so
	// B remains occupied after A's natural completion.
	if action == "" {
		timer := time.NewTimer(max(0, time.Until(aRunning.StartedAt.Add(14*time.Second))))
		defer timer.Stop()
		select {
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		case <-timer.C:
		}
	}

	b := submit(t, ctx, server, "two", 2, http.StatusCreated, http.StatusAccepted)
	waitForTask(t, ctx, server, b.ID, func(t task.Task) bool {
		return t.Status == task.Running && t.Node == workers[1].Name
	})
	t.Logf("2-GPU task %s running on %s", b.ID, workers[1].Name)

	c := submit(t, ctx, server, "one", 1, http.StatusCreated, http.StatusAccepted)
	waitForTask(t, ctx, server, c.ID, func(t task.Task) bool {
		return t.Status == task.Queued && t.Phase == "" && t.Reason == "Unschedulable" && t.Node == ""
	})
	jobUIDs := make(map[string]string)
	for _, submitted := range []task.Task{a, b, c} {
		row, err := db.Get(ctx, submitted.ID)
		if err != nil {
			t.Fatal(err)
		}
		job, err := batch.Jobs(ns.Name).Get(ctx, row.JobName, metav1.GetOptions{})
		if err != nil {
			t.Fatal(err)
		}
		worker := job.Spec.Template.Spec.Containers[0]
		request, limit := worker.Resources.Requests[gpuResource], worker.Resources.Limits[gpuResource]
		if job.Annotations[kube.TaskAnnotation] != submitted.ID || string(job.UID) != row.JobUID ||
			request.Value() != int64(submitted.GPUCount) || limit.Value() != request.Value() {
			t.Fatalf("inconsistent SQLite/Job identity or GPU allocation for task %s: %s/%s", submitted.ID, request.String(), limit.String())
		}
		jobUIDs[submitted.ID] = row.JobUID
	}

	waiting := jobPod(t, ctx, core, ns.Name, jobUIDs[c.ID])
	if waiting.Spec.NodeName != "" || !unschedulable(waiting) {
		t.Fatalf("expected unbound Unschedulable Pod: %s %+v", waiting.Spec.NodeName, waiting.Status.Conditions)
	}
	t.Logf("1-GPU task %s is queued, Pod UID %s", c.ID, waiting.UID)

	var actionPath string
	if action != "" {
		actionPath = "/api/tasks/" + a.ID + "/" + action
		var accepted task.Task
		httpJSON(t, ctx, server, "POST", actionPath, "", "", &accepted, http.StatusAccepted)
		if accepted.ID != a.ID || (final == task.Canceled && accepted.CancelRequestedAt == nil) {
			t.Fatalf("unexpected action response: %+v", accepted)
		}
	}
	archived := waitForTask(t, ctx, server, a.ID, func(t task.Task) bool { return t.Status == final && t.FinishedAt != nil })
	if actionPath != "" {
		var repeated task.Task
		httpJSON(t, ctx, server, "POST", actionPath, "", "", &repeated, http.StatusOK)
		if repeated.ID != a.ID || repeated.Status != final || repeated.FinishedAt == nil ||
			!repeated.FinishedAt.Equal(*archived.FinishedAt) {
			t.Fatalf("repeat changed terminal action result: %+v", repeated)
		}
	}
	waitForTask(t, ctx, server, c.ID, func(t task.Task) bool { return t.Status == task.Running && t.Node == workers[0].Name })
	running := jobPod(t, ctx, core, ns.Name, jobUIDs[c.ID])
	other := jobPod(t, ctx, core, ns.Name, jobUIDs[b.ID])
	if running.UID != waiting.UID || running.Spec.NodeName != workers[0].Name || !workerRunning(running) ||
		other.Spec.NodeName != workers[1].Name || !workerRunning(other) {
		t.Fatalf("handoff did not preserve the waiting Pod UID or the 2-GPU worker: A=%s/%s B=%s/%s",
			running.UID, running.Status.Phase, other.UID, other.Status.Phase)
	}
	if err := wait.PollUntilContextTimeout(ctx, 200*time.Millisecond, 5*time.Second, true, func(ctx context.Context) (bool, error) {
		overview := getOverview(t, ctx, server)
		return overview.Cluster.State == "live" && allocation(overview, workers[0].Name) == 1 &&
			allocation(overview, workers[1].Name) == 2, nil
	}); err != nil {
		t.Fatalf("overview did not converge to allocations A=1, B=2: %v", err)
	}
	t.Logf("after the task reached %s, original Pod %s runs on %s while B stays occupied", final, running.UID, running.Spec.NodeName)

	if replay := submit(t, ctx, server, "four", 4, http.StatusOK); replay.ID != a.ID || replay.Status != final {
		t.Fatalf("terminal replay returned %+v", replay)
	}
	stop()
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	reopened, err := store.Open(ctx, path)
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	restarted, stopRestarted := serve(ctx, task.NewManager(reopened, cluster, ns.Name, workers, duration))
	defer stopRestarted()
	waitForTask(t, ctx, restarted, a.ID, func(t task.Task) bool { return t.Status == final })
	retained, err := batch.Jobs(ns.Name).Get(ctx, "task-"+a.ID, metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if string(retained.UID) != jobUIDs[a.ID] {
		t.Fatalf("terminal Job identity changed after API restart: %s", retained.UID)
	}
	if final == task.Canceled && (retained.Spec.Suspend == nil || !*retained.Spec.Suspend) {
		t.Fatal("canceled Job was not retained in its suspended state")
	}
}

func serve(parent context.Context, manager *task.Manager) (*httptest.Server, func()) {
	ctx, cancel := context.WithCancel(parent)
	done := make(chan struct{})
	go func() {
		defer close(done)
		manager.Run(ctx, 500*time.Millisecond)
	}()
	server := httptest.NewServer(httpapi.New(manager))
	return server, func() {
		server.Close()
		cancel()
		<-done
	}
}

func findWorkers(t *testing.T, ctx context.Context, core coreclient.CoreV1Interface) []task.Worker {
	t.Helper()
	workers := []task.Worker{{Label: "node-a", Capacity: 4}, {Label: "node-b", Capacity: 2}}
	for i, label := range []string{"a", "b"} {
		nodes, err := core.Nodes().List(ctx, metav1.ListOptions{LabelSelector: "demo.example.com/gpu-node=" + label})
		if err != nil {
			t.Fatal(err)
		}
		if len(nodes.Items) != 1 {
			t.Fatalf("expected one worker with label %s, got %d", label, len(nodes.Items))
		}
		workers[i].Name = nodes.Items[0].Name
	}
	return workers
}

func assertIdle(t *testing.T, ctx context.Context, core coreclient.CoreV1Interface) {
	t.Helper()
	pods, err := core.Pods("").List(ctx, metav1.ListOptions{})
	if err != nil {
		t.Fatal(err)
	}
	for _, pod := range pods.Items {
		if pod.Status.Phase == corev1.PodSucceeded || pod.Status.Phase == corev1.PodFailed {
			continue
		}
		for _, containers := range [][]corev1.Container{pod.Spec.Containers, pod.Spec.InitContainers} {
			for _, c := range containers {
				request, limit := c.Resources.Requests[gpuResource], c.Resources.Limits[gpuResource]
				if request.Sign() > 0 || limit.Sign() > 0 {
					t.Fatalf("test requires idle GPUs, found %s/%s", pod.Namespace, pod.Name)
				}
			}
		}
	}
}

func submit(t *testing.T, ctx context.Context, server *httptest.Server, key string, gpu int, expected ...int) task.Task {
	t.Helper()
	payload := fmt.Sprintf(`{"name":"%s GPU integration","gpu_count":%d}`, key, gpu)
	var result task.Task
	httpJSON(t, ctx, server, "POST", "/api/tasks", key, payload, &result, expected...)
	if result.ID == "" {
		t.Fatal("submission response did not include a task ID")
	}
	return result
}

func getOverview(t *testing.T, ctx context.Context, server *httptest.Server) task.Overview {
	t.Helper()
	var result task.Overview
	httpJSON(t, ctx, server, "GET", "/api/overview", "", "", &result, http.StatusOK)
	return result
}

func httpJSON(t *testing.T, ctx context.Context, server *httptest.Server, method, path, key, body string, result any, expected ...int) {
	t.Helper()
	req, err := http.NewRequestWithContext(ctx, method, server.URL+path, bytes.NewBufferString(body))
	if err != nil {
		t.Fatal(err)
	}
	if key != "" {
		req.Header.Set("Idempotency-Key", key)
		req.Header.Set("Content-Type", "application/json")
	}
	res, err := server.Client().Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer res.Body.Close()
	if !slices.Contains(expected, res.StatusCode) {
		payload, _ := io.ReadAll(res.Body)
		t.Fatalf("%s %s returned %d, expected one of %v: %s", method, path, res.StatusCode, expected, payload)
	}
	if err := json.NewDecoder(res.Body).Decode(result); err != nil {
		t.Fatal(err)
	}
}

func waitForTask(t *testing.T, ctx context.Context, server *httptest.Server, id string, accept func(task.Task) bool) task.Task {
	t.Helper()
	var latest task.Task
	err := wait.PollUntilContextTimeout(ctx, 400*time.Millisecond, 85*time.Second, true, func(ctx context.Context) (bool, error) {
		for _, candidate := range getOverview(t, ctx, server).Tasks {
			if candidate.ID == id {
				latest = candidate
				return accept(latest), nil
			}
		}
		return false, nil
	})
	if err != nil {
		t.Fatalf("waiting for task %s: %v (last state: %+v)", id, err, latest)
	}
	return latest
}

func jobPod(t *testing.T, ctx context.Context, core coreclient.CoreV1Interface, namespace, uid string) *corev1.Pod {
	t.Helper()
	pods, err := core.Pods(namespace).List(ctx, metav1.ListOptions{})
	if err != nil {
		t.Fatal(err)
	}
	for i := range pods.Items {
		pod := &pods.Items[i]
		if owner := metav1.GetControllerOf(pod); owner != nil && owner.Kind == "Job" && string(owner.UID) == uid {
			return pod
		}
	}
	t.Fatalf("no Pod owned by Job UID %s", uid)
	return nil
}

func unschedulable(pod *corev1.Pod) bool {
	for _, condition := range pod.Status.Conditions {
		if condition.Type == corev1.PodScheduled && condition.Status == corev1.ConditionFalse && condition.Reason == "Unschedulable" {
			return true
		}
	}
	return false
}

func workerRunning(pod *corev1.Pod) bool {
	for _, status := range pod.Status.ContainerStatuses {
		if status.Name == "worker" && status.State.Running != nil {
			return true
		}
	}
	return false
}

func allocation(overview task.Overview, name string) int {
	for _, node := range overview.Cluster.Nodes {
		if node.Name == name && node.Allocated != nil {
			return *node.Allocated
		}
	}
	return -1
}
