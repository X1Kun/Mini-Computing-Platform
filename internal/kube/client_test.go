package kube

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/X1Kun/Mini-Computing-Platform/internal/task"
	batchclient "k8s.io/client-go/kubernetes/typed/batch/v1"
	"k8s.io/client-go/rest"
)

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
