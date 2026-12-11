//go:build integration

package integration

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/X1Kun/Mini-Computing-Platform/internal/kube"
	"github.com/X1Kun/Mini-Computing-Platform/internal/task"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/watch"
)

const observerCadence = 200 * time.Millisecond

type transition struct {
	taskID string
	status task.Status
}

type comparisonObserver struct {
	mu        sync.Mutex
	api       map[transition]time.Time
	kube      map[transition]time.Time
	pods      map[types.UID]*corev1.Pod
	jobs      map[types.UID]*batchv1.Job
	firstLive time.Time
	health    []healthSample
	watchErr  error
}

type healthSample struct {
	at    time.Time
	state string
}

func startComparisonObserver(ctx context.Context, url string) *comparisonObserver {
	o := &comparisonObserver{
		api: make(map[transition]time.Time), kube: make(map[transition]time.Time),
		pods: make(map[types.UID]*corev1.Pod), jobs: make(map[types.UID]*batchv1.Job),
	}
	go func() {
		ticker := time.NewTicker(observerCadence)
		defer ticker.Stop()
		for ctx.Err() == nil {
			overview, err := readOverview(ctx, url)
			at := time.Now()
			o.mu.Lock()
			if err == nil {
				if overview.Cluster.State == "live" && o.firstLive.IsZero() {
					o.firstLive = at
				}
				for _, row := range overview.Tasks {
					if (row.Status == task.Running && row.Phase == "") || row.Status.Terminal() {
						rememberTransition(o.api, transition{row.ID, row.Status}, at)
					}
				}
			}
			state := overview.Cluster.State
			if err != nil {
				state = "error"
			}
			o.health = append(o.health, healthSample{at, state})
			o.mu.Unlock()

			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
			}
		}
	}()
	return o
}

func (o *comparisonObserver) watchWorkload(t *testing.T, ctx context.Context, fixture kindFixture) {
	t.Helper()
	jobs := fixture.batch.Jobs(fixture.namespace)
	pods := fixture.core.Pods(fixture.namespace)
	jobList, err := jobs.List(ctx, metav1.ListOptions{})
	if err != nil {
		t.Fatal(err)
	}
	podList, err := pods.List(ctx, metav1.ListOptions{})
	if err != nil {
		t.Fatal(err)
	}
	jobWatch, err := jobs.Watch(ctx, metav1.ListOptions{ResourceVersion: jobList.ResourceVersion})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(jobWatch.Stop)
	podWatch, err := pods.Watch(ctx, metav1.ListOptions{ResourceVersion: podList.ResourceVersion})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(podWatch.Stop)

	o.mu.Lock()
	for i := range jobList.Items {
		job := &jobList.Items[i]
		o.jobs[job.UID] = job
	}
	for i := range podList.Items {
		pod := &podList.Items[i]
		o.pods[pod.UID] = pod
	}
	o.mu.Unlock()
	go o.observeKubernetes(ctx, jobWatch, podWatch)
}

func (o *comparisonObserver) observeKubernetes(ctx context.Context, jobs, pods watch.Interface) {
	for {
		select {
		case <-ctx.Done():
			return
		case event, ok := <-jobs.ResultChan():
			if event.Type == watch.Bookmark {
				continue
			}
			job, _ := event.Object.(*batchv1.Job)
			if !ok || job == nil || event.Type == watch.Error {
				o.failWatch(ctx, "Job", event)
				return
			}
			at := time.Now()
			o.mu.Lock()
			o.jobs[job.UID] = job
			o.observeJob(job.UID, at)
			o.mu.Unlock()
		case event, ok := <-pods.ResultChan():
			if event.Type == watch.Bookmark {
				continue
			}
			pod, _ := event.Object.(*corev1.Pod)
			if !ok || pod == nil || event.Type == watch.Error {
				o.failWatch(ctx, "Pod", event)
				return
			}
			at := time.Now()
			o.mu.Lock()
			if event.Type == watch.Deleted {
				delete(o.pods, pod.UID)
			} else {
				o.pods[pod.UID] = pod
			}
			if owner := metav1.GetControllerOf(pod); owner != nil {
				if job := o.jobs[owner.UID]; job != nil {
					if event.Type != watch.Deleted && workerRunning(pod) {
						rememberTransition(o.kube, transition{job.Annotations[kube.TaskAnnotation], task.Running}, at)
					}
					o.observeJob(job.UID, at)
				}
			}
			o.mu.Unlock()
		}
	}
}

func (o *comparisonObserver) failWatch(ctx context.Context, kind string, event watch.Event) {
	o.mu.Lock()
	defer o.mu.Unlock()
	if ctx.Err() == nil {
		o.watchErr = fmt.Errorf("%s observer watch interrupted (%s): %v", kind, event.Type, event.Object)
	}
}

func (o *comparisonObserver) observeJob(uid types.UID, at time.Time) {
	job := o.jobs[uid]
	id := job.Annotations[kube.TaskAnnotation]
	for _, condition := range job.Status.Conditions {
		if condition.Status != corev1.ConditionTrue {
			continue
		}
		switch condition.Type {
		case batchv1.JobComplete:
			rememberTransition(o.kube, transition{id, task.Completed}, at)
		case batchv1.JobSuspended:
			if job.Spec.Suspend != nil && *job.Spec.Suspend && o.noActivePod(uid) {
				rememberTransition(o.kube, transition{id, task.Canceled}, at)
			}
		}
	}
}

func (o *comparisonObserver) noActivePod(jobUID types.UID) bool {
	for _, pod := range o.pods {
		owner := metav1.GetControllerOf(pod)
		if owner != nil && owner.UID == jobUID && pod.Status.Phase != corev1.PodSucceeded && pod.Status.Phase != corev1.PodFailed {
			return false
		}
	}
	return true
}

func rememberTransition(times map[transition]time.Time, key transition, at time.Time) {
	if times[key].IsZero() {
		times[key] = at
	}
}
