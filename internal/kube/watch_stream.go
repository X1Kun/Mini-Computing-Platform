package kube

import (
	"context"
	"sync"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/watch"
	"k8s.io/client-go/tools/cache"
)

type resourceWatch struct {
	informer     cache.SharedIndexInformer
	connected    bool
	listedAt     time.Time
	observedAt   time.Time
	objects      map[types.UID]receivedObject
	ownerChanges map[types.UID]time.Time
}

type receivedObject struct {
	version string
	at      time.Time
	owner   types.UID
}

// The informer index can lag behind the reflector's channel. Track the list
// and watch revisions at receipt so HasSynced alone cannot bless stale data
// after a reconnect. Resource versions are compared only for equality.
func (s *resourceWatch) start(
	ctx context.Context, mu *sync.Mutex, prototype runtime.Object,
	list func(context.Context, metav1.ListOptions) (runtime.Object, error),
	open func(context.Context, metav1.ListOptions) (watch.Interface, error),
	ownerOf func(runtime.Object) types.UID, interrupt func(),
) {
	disconnected := func() {
		mu.Lock()
		defer mu.Unlock()
		s.connected = false
		interrupt()
	}
	s.informer = cache.NewSharedIndexInformer(&cache.ListWatch{
		ListFunc: func(opts metav1.ListOptions) (runtime.Object, error) {
			// One fresh list of the dedicated namespace supplies the new baseline.
			opts.ResourceVersion, opts.ResourceVersionMatch, opts.Limit = "", "", 0
			listCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
			defer cancel()
			result, err := list(listCtx, opts)
			if err != nil {
				if ctx.Err() == nil {
					disconnected()
				}
				return nil, err
			}
			at := time.Now().UTC()
			items, err := meta.ExtractList(result)
			if err != nil {
				return nil, err
			}
			objects := make(map[types.UID]receivedObject, len(items))
			for _, item := range items {
				obj := item.(metav1.Object)
				state := receivedObject{version: obj.GetResourceVersion(), at: at}
				if ownerOf != nil {
					state.owner = ownerOf(item)
				}
				objects[obj.GetUID()] = state
			}
			mu.Lock()
			s.connected = false
			s.listedAt, s.observedAt = at, at
			s.objects, s.ownerChanges = objects, make(map[types.UID]time.Time)
			mu.Unlock()
			return result, nil
		},
		WatchFunc: func(opts metav1.ListOptions) (watch.Interface, error) {
			stream, err := open(ctx, opts)
			if err != nil {
				if ctx.Err() == nil {
					disconnected()
					// The reflector otherwise retries some connection errors with
					// its old version. Ask it for a fresh list after a known gap.
					return nil, apierrors.NewResourceExpired(err.Error())
				}
				return nil, err
			}
			mu.Lock()
			s.connected = true
			mu.Unlock()
			watchCtx, stop := context.WithCancel(ctx)
			out := &relayingWatch{stop: stop, events: make(chan watch.Event)}
			go relayWatch(watchCtx, stream, out.events, disconnected, func(event watch.Event) {
				mu.Lock()
				defer mu.Unlock()
				s.record(event, ownerOf)
			})
			return out, nil
		},
	}, prototype, 0, cache.Indexers{})
}

func (s *resourceWatch) record(event watch.Event, ownerOf func(runtime.Object) types.UID) {
	obj, ok := event.Object.(metav1.Object)
	if !ok || (event.Type != watch.Added && event.Type != watch.Modified && event.Type != watch.Deleted) {
		return
	}
	at := time.Now().UTC()
	uid := obj.GetUID()
	if previous := s.objects[uid]; previous.owner != "" {
		s.ownerChanges[previous.owner] = at
	}
	if event.Type == watch.Deleted {
		delete(s.objects, uid)
	} else {
		state := receivedObject{version: obj.GetResourceVersion(), at: at}
		if ownerOf != nil {
			state.owner = ownerOf(event.Object)
			if state.owner != "" {
				s.ownerChanges[state.owner] = at
			}
		}
		s.objects[uid] = state
	}
	s.observedAt = at
}

func (s *resourceWatch) current() ([]any, bool) {
	if !s.connected || s.informer == nil || !s.informer.HasSynced() {
		return nil, false
	}
	items := s.informer.GetStore().List()
	if len(items) != len(s.objects) {
		return nil, false
	}
	for _, item := range items {
		obj := item.(metav1.Object)
		if known, ok := s.objects[obj.GetUID()]; !ok || known.version != obj.GetResourceVersion() {
			return nil, false
		}
	}
	return items, true
}

type relayingWatch struct {
	stop   context.CancelFunc
	events chan watch.Event
}

func (w *relayingWatch) Stop()                          { w.stop() }
func (w *relayingWatch) ResultChan() <-chan watch.Event { return w.events }

func relayWatch(ctx context.Context, stream watch.Interface, out chan<- watch.Event, disconnected func(), record func(watch.Event)) {
	defer stream.Stop()
	defer close(out)
	for {
		select {
		case <-ctx.Done():
			return
		case event, ok := <-stream.ResultChan():
			ended := !ok || event.Type == watch.Error
			if ended {
				if ctx.Err() != nil {
					return
				}
				disconnected()
				// Signal a relist for EOF and all server-side stream errors.
				// An idle, still-open watch never enters this path.
				event = watch.Event{Type: watch.Error, Object: &apierrors.NewResourceExpired("watch interrupted").ErrStatus}
			} else {
				record(event)
			}
			select {
			case out <- event:
			case <-ctx.Done():
				return
			}
			if ended {
				return
			}
		}
	}
}
