package kube

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/wait"
	"k8s.io/apimachinery/pkg/watch"
	"k8s.io/client-go/tools/cache"
)

func TestWatchRequiresAppliedListAfterInterruptedStream(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	var stream resourceWatch
	var mu sync.Mutex
	var lists atomic.Int32
	watches := make(chan *watch.RaceFreeFakeWatcher, 4)
	interruptions := make(chan struct{}, 8)
	relist := make(chan struct{})
	controller := true
	pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{
		Name: "custom-pod", Namespace: "tasks", UID: "pod", ResourceVersion: "10",
		Labels: map[string]string{"custom": "value"},
		OwnerReferences: []metav1.OwnerReference{{
			APIVersion: "batch/v1", Kind: "Job", Name: "job", UID: "job-uid", Controller: &controller,
		}},
	}}
	stream.start(ctx, &mu, &corev1.Pod{}, func(ctx context.Context, _ metav1.ListOptions) (runtime.Object, error) {
		switch lists.Add(1) {
		case 1:
			return nil, errors.New("initial LIST failed")
		case 2:
			return &corev1.PodList{ListMeta: metav1.ListMeta{ResourceVersion: "10"}, Items: []corev1.Pod{*pod}}, nil
		default:
			select {
			case <-relist:
			case <-ctx.Done():
				return nil, ctx.Err()
			}
			updated := pod.DeepCopy()
			updated.ResourceVersion, updated.Spec.NodeName = "20", "node-a"
			return &corev1.PodList{ListMeta: metav1.ListMeta{ResourceVersion: "20"}, Items: []corev1.Pod{*updated}}, nil
		}
	}, func(context.Context, metav1.ListOptions) (watch.Interface, error) {
		w := watch.NewRaceFreeFake()
		watches <- w
		return w, nil
	}, func(object runtime.Object) types.UID {
		return podJobOwner(object.(*corev1.Pod)).UID
	}, func() { interruptions <- struct{}{} })
	done := make(chan struct{})
	go func() {
		defer close(done)
		stream.informer.Run(ctx.Done())
	}()
	defer func() {
		cancel()
		<-done
	}()

	awaitWatchTest(t, ctx, interruptions)
	awaitCurrentPod(t, ctx, &mu, &stream, "10")
	first := awaitWatchTest(t, ctx, watches)
	first.Stop()
	awaitWatchTest(t, ctx, interruptions)
	mu.Lock()
	_, ready := stream.current()
	mu.Unlock()
	if ready {
		t.Fatal("closed watch still reported a trustworthy cache")
	}
	close(relist)
	second := awaitWatchTest(t, ctx, watches)
	awaitCurrentPod(t, ctx, &mu, &stream, "20")

	second.Error(&apierrors.NewResourceExpired("compacted resource version").ErrStatus)
	awaitWatchTest(t, ctx, interruptions)
	third := awaitWatchTest(t, ctx, watches)
	awaitCurrentPod(t, ctx, &mu, &stream, "20")
	removed := pod.DeepCopy()
	removed.ResourceVersion = "21"
	third.Delete(removed)
	if err := wait.PollUntilContextCancel(ctx, 5*time.Millisecond, true, func(context.Context) (bool, error) {
		mu.Lock()
		defer mu.Unlock()
		items, ready := stream.current()
		return ready && len(items) == 0 && stream.ownerChanges["job-uid"].After(stream.listedAt), nil
	}); err != nil {
		t.Fatal("empty informer store did not acknowledge delete:", err)
	}
}

func awaitCurrentPod(t *testing.T, ctx context.Context, mu *sync.Mutex, stream *resourceWatch, version string) {
	t.Helper()
	if err := wait.PollUntilContextCancel(ctx, 5*time.Millisecond, true, func(context.Context) (bool, error) {
		mu.Lock()
		defer mu.Unlock()
		items, ready := stream.current()
		return ready && len(items) == 1 && items[0].(*corev1.Pod).ResourceVersion == version, nil
	}); err != nil {
		t.Fatal("Pod cache never became current:", err)
	}
}

func awaitWatchTest[T any](t *testing.T, ctx context.Context, values <-chan T) T {
	t.Helper()
	select {
	case value := <-values:
		return value
	case <-ctx.Done():
		t.Fatal(ctx.Err())
		var zero T
		return zero
	}
}

func TestInformerDeletionTombstoneEnqueuesTask(t *testing.T) {
	ids := make(chan string, 1)
	handler := taskChanges(func(obj any) string {
		return obj.(*corev1.Pod).Annotations[TaskAnnotation]
	}, func(id string) { ids <- id })
	handler.OnDelete(cache.DeletedFinalStateUnknown{
		Key: "tasks/custom-pod",
		Obj: &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Annotations: map[string]string{TaskAnnotation: "task-id"}}},
	})
	select {
	case id := <-ids:
		if id != "task-id" {
			t.Fatal(id)
		}
	default:
		t.Fatal("delete tombstone did not enqueue its task")
	}
}
