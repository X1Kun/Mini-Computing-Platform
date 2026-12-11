package task

import (
	"context"
	"errors"
	"log/slog"
	"sync/atomic"
	"time"

	"k8s.io/client-go/util/workqueue"
)

const watchBatchSize = 16

type informerRun struct {
	manager *Manager
	source  WatchCache
	queue   workqueue.RateLimitingInterface
	wake    chan struct{}
	epoch   atomic.Uint64
	started time.Time

	binding      Binding
	nodes        []Node
	verified     uint64
	clusterReady bool
	enqueued     uint64
	synced       bool
	publish      bool
}

func (m *Manager) RunInformer(ctx context.Context, source WatchCache, nodeInterval, auditInterval time.Duration) {
	r := &informerRun{
		manager: m, source: source, wake: make(chan struct{}, 1), started: time.Now(),
		queue: workqueue.NewNamedRateLimitingQueue(workqueue.DefaultControllerRateLimiter(), "gpu-tasks"),
	}
	defer r.queue.ShutDown()
	cacheCtx, stopCache := context.WithCancel(ctx)
	watchDone := make(chan struct{})
	go func() {
		defer close(watchDone)
		source.Run(cacheCtx, r.enqueue, r.interrupt)
	}()
	defer func() {
		stopCache()
		<-watchDone
	}()

	nodes := time.NewTicker(nodeInterval)
	audit := time.NewTicker(auditInterval)
	retry := time.NewTicker(150 * time.Millisecond)
	defer nodes.Stop()
	defer audit.Stop()
	defer retry.Stop()

	r.liveAudit(ctx)
	r.checkCluster(ctx)
	for ctx.Err() == nil {
		select {
		case <-ctx.Done():
			return
		case <-nodes.C:
			r.checkCluster(ctx)
		case <-audit.C:
			r.liveAudit(ctx)
		case <-retry.C:
			// Delayed workqueue retries and initial synchronization can become
			// ready without a Job or Pod handler notification.
		case <-r.wake:
		}
		r.advance(ctx)
	}
}

func (r *informerRun) notify() {
	select {
	case r.wake <- struct{}{}:
	default:
	}
}

func (r *informerRun) enqueue(id string) {
	r.queue.Add(id)
	r.notify()
}

func (r *informerRun) interrupt() {
	r.epoch.Add(1)
	r.manager.markWatchedStale()
	r.notify()
}

func (r *informerRun) liveAudit(ctx context.Context) {
	if err := r.manager.syncCluster(ctx); err != nil && ctx.Err() == nil {
		slog.Warn("live reconciliation audit deferred", "error", err)
	}
}

func (r *informerRun) checkCluster(ctx context.Context) {
	epoch := r.epoch.Load()
	binding, err := r.manager.verifyCluster(ctx, clusterTimeout)
	var nodes []Node
	if err == nil {
		read, cancel := context.WithTimeout(ctx, clusterTimeout)
		nodes, err = r.manager.cluster.Nodes(read)
		cancel()
	}
	if err != nil {
		if r.clusterReady && ctx.Err() == nil {
			slog.Warn("cached reconciliation waiting for cluster verification", "error", err)
		}
		r.manager.markStale()
		r.clusterReady = false
		return
	}
	r.binding, r.nodes = binding, nodes
	r.clusterReady, r.publish, r.verified = true, true, epoch
}

func (r *informerRun) advance(ctx context.Context) {
	epoch := r.epoch.Load()
	if r.synced && r.enqueued == epoch && r.queue.Len() == 0 && !r.publish {
		return
	}
	sample, ready := r.source.Snapshot()
	if !ready {
		if r.synced && r.enqueued != epoch {
			slog.Warn("informer reconciliation degraded; using live audits")
			r.synced = false
		}
		return
	}
	if r.clusterReady && (r.verified != epoch || !r.synced) {
		// A relist may have opened in a recreated namespace. Check its UID
		// after obtaining the cache sample, even between regular checks.
		r.checkCluster(ctx)
	}
	stillCurrent := func() bool { return epoch == r.epoch.Load() }
	if !r.clusterReady || r.verified != epoch || !stillCurrent() {
		return
	}
	if !r.synced || r.enqueued != epoch {
		read, cancel := context.WithTimeout(ctx, clusterTimeout)
		pending, err := r.manager.store.List(read, true)
		cancel()
		if err != nil {
			slog.Warn("informer reconciliation could not load pending tasks", "error", err)
			return
		}
		for _, row := range pending {
			r.queue.Add(row.ID)
		}
		slog.Info("informer caches current", "elapsed", time.Since(r.started),
			"at", time.Now().UTC().Format(time.RFC3339Nano), "interruption_count", epoch)
		r.synced, r.enqueued, r.publish = true, epoch, true
	}

	pods := indexPods(sample.Pods, sample.PodsObservedAt, sample.PodsObservedAt)
	if r.queue.Len() > 0 {
		round := reconciliationRound{watch: &sample, pods: pods, stillCurrent: stillCurrent}
		r.processBatch(ctx, &round)
		r.publish = true
	}
	if r.publish && stillCurrent() {
		read, cancel := context.WithTimeout(ctx, clusterTimeout)
		err := r.manager.publishSnapshot(read, r.binding, pods, r.nodes, stillCurrent)
		cancel()
		if err != nil {
			r.manager.markWatchedStale()
			slog.Warn("informer overview publication deferred", "error", err)
			return
		}
		r.publish = false
	}
}

func (r *informerRun) processBatch(ctx context.Context, round *reconciliationRound) {
	results := make(map[string]error, watchBatchSize)
	for len(results) < watchBatchSize && r.queue.Len() > 0 && ctx.Err() == nil && round.stillCurrent() {
		item, stopped := r.queue.Get()
		if stopped {
			break
		}
		id := item.(string)
		attempt, cancel := context.WithTimeout(ctx, clusterTimeout)
		_, err := r.manager.reconcileTask(attempt, id, round)
		cancel()
		results[id] = err
	}
	for _, id := range r.manager.archiveTerminalJobs(ctx, round.terminalJobs, round.stillCurrent(), round.stillCurrent) {
		results[id] = errObservationChanged
	}
	for id, err := range results {
		switch {
		case err == nil || errors.Is(err, ErrTaskNotFound):
			r.queue.Forget(id)
		default:
			r.queue.AddRateLimited(id)
			if !errors.Is(err, errObservationChanged) && ctx.Err() == nil {
				slog.Warn("informer task reconciliation deferred", "task_id", id, "error", err)
			}
		}
		r.queue.Done(id)
	}
	if r.queue.Len() > 0 {
		r.notify()
	}
}
