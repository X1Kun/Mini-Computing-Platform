package kube

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/X1Kun/Mini-Computing-Platform/internal/task"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	batchclient "k8s.io/client-go/kubernetes/typed/batch/v1"
	coreclient "k8s.io/client-go/kubernetes/typed/core/v1"
	"k8s.io/client-go/rest"
)

func TestPodsUsesControllerOwnershipWithManualSelector(t *testing.T) {
	manualSelector := true
	job := &batchv1.Job{
		ObjectMeta: metav1.ObjectMeta{Name: "manual-job", UID: "confirmed-job"},
		Spec: batchv1.JobSpec{
			ManualSelector: &manualSelector,
			Selector:       &metav1.LabelSelector{MatchLabels: map[string]string{"workload": "manual"}},
		},
	}
	owner := metav1.NewControllerRef(job, batchv1.SchemeGroupVersion.WithKind("Job"))
	running := corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name: "manual-worker", Labels: job.Spec.Selector.MatchLabels, OwnerReferences: []metav1.OwnerReference{*owner},
		},
		Spec: corev1.PodSpec{NodeName: "worker-a"},
		Status: corev1.PodStatus{
			Phase: corev1.PodRunning,
			ContainerStatuses: []corev1.ContainerStatus{{
				Name: workerName, State: corev1.ContainerState{Running: &corev1.ContainerStateRunning{}},
			}},
		},
	}
	foreign := running.DeepCopy()
	foreign.Name = "foreign-worker"
	foreign.Labels[batchv1.ControllerUidLabel] = string(job.UID)
	foreign.OwnerReferences[0].UID = types.UID("other-job")
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/api/v1/namespaces/tasks/pods" || r.URL.Query().Get("labelSelector") != "" {
			t.Errorf("expected an unfiltered namespace list, got %s", r.URL)
		}
		w.Header().Set("Content-Type", "application/json")
		if err := json.NewEncoder(w).Encode(corev1.PodList{Items: []corev1.Pod{running, *foreign}}); err != nil {
			t.Error(err)
		}
	}))
	defer server.Close()
	core, err := coreclient.NewForConfig(&rest.Config{Host: server.URL})
	if err != nil {
		t.Fatal(err)
	}
	client := templateClient(t)
	client.core = core
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	pods, err := client.Pods(ctx, string(job.UID))
	if err != nil || len(pods) != 1 || pods[0].Name != running.Name || !pods[0].WorkerRunning {
		t.Fatalf("expected the owned worker, got %+v err=%v", pods, err)
	}
}

func TestCreateDoesNotRetryAnAmbiguousResponseInsideOneAttempt(t *testing.T) {
	var calls atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost || r.URL.Path != "/apis/batch/v1/namespaces/tasks/jobs" {
			t.Errorf("unexpected Kubernetes request %s %s", r.Method, r.URL.Path)
		}
		w.Header().Set("Content-Type", "application/json")
		if calls.Add(1) == 1 {
			w.Header().Set("Retry-After", "1")
			w.WriteHeader(http.StatusInternalServerError)
			fmt.Fprint(w, `{"kind":"Status","apiVersion":"v1","status":"Failure","reason":"InternalError","code":500}`)
			return
		}
		w.WriteHeader(http.StatusBadRequest)
		fmt.Fprint(w, `{"kind":"Status","apiVersion":"v1","status":"Failure","reason":"BadRequest","code":400}`)
	}))
	defer server.Close()
	batch, err := batchclient.NewForConfig(&rest.Config{Host: server.URL})
	if err != nil {
		t.Fatal(err)
	}
	client := templateClient(t)
	client.batch = batch
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_, err = client.CreateJob(ctx, task.Task{ID: "id", JobName: "task-id", Namespace: "tasks", GPUCount: 1, DurationSeconds: 60})
	if err == nil || errors.Is(err, task.ErrJobRejected) || calls.Load() != 1 {
		t.Fatalf("ambiguous result was retried or classified as definitive: calls=%d error=%v", calls.Load(), err)
	}
}

func TestCreateOnlyClassifiesExplicitJobValidationAsDefinitive(t *testing.T) {
	for _, tc := range []struct {
		reason     string
		code       int
		definitive bool
	}{
		{"Forbidden", http.StatusForbidden, false},
		{"Unauthorized", http.StatusUnauthorized, false},
		{"BadRequest", http.StatusBadRequest, false},
		{"Invalid", http.StatusUnprocessableEntity, true},
	} {
		t.Run(tc.reason, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(tc.code)
				fmt.Fprintf(w, `{"kind":"Status","apiVersion":"v1","status":"Failure","reason":%q,"code":%d}`, tc.reason, tc.code)
			}))
			defer server.Close()
			client := templateClient(t)
			var err error
			client.batch, err = batchclient.NewForConfig(&rest.Config{Host: server.URL})
			if err != nil {
				t.Fatal(err)
			}
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			_, err = client.CreateJob(ctx, task.Task{ID: "id", JobName: "task-id", Namespace: "tasks", GPUCount: 1, DurationSeconds: 60})
			if err == nil || errors.Is(err, task.ErrJobRejected) != tc.definitive {
				t.Fatalf("error %v, wanted definitive=%t", err, tc.definitive)
			}
		})
	}
}

func TestBuildJobUsesPersistedSettingsAndDoesNotMutateTemplate(t *testing.T) {
	client := templateClient(t)
	client.gpu = "other.example.com/gpu"
	client.config.WorkerImage = "local/worker:test"
	first := client.buildJob(task.Task{ID: "one", Namespace: "tasks", JobName: "task-one", GPUCount: 2, DurationSeconds: 15})
	second := client.buildJob(task.Task{ID: "two", Namespace: "tasks", JobName: "task-two", GPUCount: 1, DurationSeconds: 90})
	if first.Spec.Template.Spec.SchedulerName != gpuScheduler || second.Spec.Template.Spec.SchedulerName != gpuScheduler {
		t.Fatal("built Jobs should select the GPU scheduler from the kind template")
	}
	worker := first.Spec.Template.Spec.Containers[0]
	request, limit := worker.Resources.Requests[client.gpu], worker.Resources.Limits[client.gpu]
	if first.Annotations[TaskAnnotation] != "one" || first.Name != "task-one" || first.Namespace != "tasks" ||
		first.Spec.Template.Spec.NodeName != "" || worker.Image != client.config.WorkerImage ||
		worker.Env[0].Value != "15" || request.Value() != 2 || limit.Value() != 2 {
		t.Fatalf("unexpected built Job: %+v", first.Spec.Template.Spec)
	}
	if _, ok := worker.Resources.Requests[defaultResource]; ok {
		t.Fatal("default GPU request remained alongside the configured GPU resource")
	}
	other := second.Spec.Template.Spec.Containers[0]
	defaultGPU := client.template.Spec.Template.Spec.Containers[0].Resources.Requests[defaultResource]
	if second.Annotations[TaskAnnotation] != "two" || other.Env[0].Value != "90" || defaultGPU.Value() != 4 {
		t.Fatal("building a Job mutated the source template or the other Job")
	}
}

func templateClient(t *testing.T) *Client {
	t.Helper()
	template, err := loadTemplate(filepath.Join("..", "..", "config", "kind", "gpu-job.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	return &Client{template: template, gpu: defaultResource, config: Config{Namespace: "tasks"}}
}
