package kube

import (
	"context"
	"log/slog"
	"sync"
	"time"

	"github.com/X1Kun/Mini-Computing-Platform/internal/task"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/cache"
)

type informerCache struct {
	client *Client
	mu     sync.Mutex
	jobs   resourceWatch
	pods   resourceWatch
}

func (c *Client) WatchCache() task.WatchCache {
	return &informerCache{client: c}
}

func (c *informerCache) Run(ctx context.Context, enqueue func(string), interrupt func()) {
	started := time.Now()
	namespace := c.client.config.Namespace
	jobs, pods := c.client.batch.Jobs(namespace), c.client.core.Pods(namespace)
	c.mu.Lock()
	c.jobs.start(ctx, &c.mu, &batchv1.Job{}, func(ctx context.Context, opts metav1.ListOptions) (runtime.Object, error) {
		return jobs.List(ctx, opts)
	}, jobs.Watch, nil, interrupt)
	c.pods.start(ctx, &c.mu, &corev1.Pod{}, func(ctx context.Context, opts metav1.ListOptions) (runtime.Object, error) {
		return pods.List(ctx, opts)
	}, pods.Watch, func(object runtime.Object) types.UID {
		if owner := podJobOwner(object.(*corev1.Pod)); owner != nil {
			return owner.UID
		}
		return ""
	}, interrupt)
	c.mu.Unlock()

	jobKey := func(obj any) string {
		job, ok := obj.(*batchv1.Job)
		if ok {
			return job.Annotations[TaskAnnotation]
		}
		return ""
	}
	podKey := func(obj any) string {
		pod, ok := obj.(*corev1.Pod)
		if !ok {
			return ""
		}
		owner := podJobOwner(pod)
		if owner == nil {
			return ""
		}
		obj, found, err := c.jobs.informer.GetStore().GetByKey(namespace + "/" + owner.Name)
		if err != nil || !found || obj.(*batchv1.Job).UID != owner.UID {
			return ""
		}
		return jobKey(obj)
	}
	// Both informers are new, so registration happens before either starts.
	_, _ = c.jobs.informer.AddEventHandler(taskChanges(jobKey, enqueue))
	_, _ = c.pods.informer.AddEventHandler(taskChanges(podKey, enqueue))

	var group sync.WaitGroup
	for _, stream := range []*resourceWatch{&c.jobs, &c.pods} {
		group.Add(1)
		go func() {
			defer group.Done()
			stream.informer.Run(ctx.Done())
		}()
	}
	if cache.WaitForCacheSync(ctx.Done(), c.jobs.informer.HasSynced, c.pods.informer.HasSynced) {
		slog.Info("informer initial sync", "elapsed", time.Since(started))
	}
	group.Wait()
}

func taskChanges(taskID func(any) string, enqueue func(string)) cache.ResourceEventHandler {
	add := func(obj any) {
		if id := taskID(obj); id != "" {
			enqueue(id)
		}
	}
	return cache.ResourceEventHandlerFuncs{
		AddFunc: add,
		UpdateFunc: func(old, current any) {
			newID := taskID(current)
			if oldID := taskID(old); oldID != "" && oldID != newID {
				enqueue(oldID)
			}
			if newID != "" {
				enqueue(newID)
			}
		},
		DeleteFunc: func(obj any) {
			if tombstone, ok := obj.(cache.DeletedFinalStateUnknown); ok {
				obj = tombstone.Obj
			}
			add(obj)
		},
	}
}

func (c *informerCache) Snapshot() (task.WatchSnapshot, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	jobs, jobsReady := c.jobs.current()
	pods, podsReady := c.pods.current()
	if !jobsReady || !podsReady {
		return task.WatchSnapshot{}, false
	}

	sample := task.WatchSnapshot{
		Jobs:         make(map[string]task.WatchedJob, len(jobs)),
		Pods:         make([]task.Pod, 0, len(pods)),
		PodChanges:   make(map[string]time.Time, len(c.pods.ownerChanges)),
		PodsListedAt: c.pods.listedAt, PodsObservedAt: c.pods.observedAt,
	}
	for _, object := range jobs {
		job := object.(*batchv1.Job)
		sample.Jobs[job.Name] = task.WatchedJob{Job: jobObservation(job), At: c.jobs.objects[job.UID].at}
	}
	for _, object := range pods {
		pod := object.(*corev1.Pod)
		if owner := podJobOwner(pod); owner != nil {
			observation := podObservation(pod, c.client.gpu)
			observation.JobUID = string(owner.UID)
			sample.Pods = append(sample.Pods, observation)
		}
	}
	for uid, at := range c.pods.ownerChanges {
		sample.PodChanges[string(uid)] = at
	}
	return sample, true
}
