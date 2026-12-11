package task

import (
	"context"
	"errors"
	"time"
)

var errObservationChanged = errors.New("watched observation was superseded")

// WatchCache exposes a snapshot only when both scoped watches are established
// and the informer stores have consumed their received list and watch data.
type WatchCache interface {
	Run(ctx context.Context, enqueue func(string), interrupt func())
	Snapshot() (WatchSnapshot, bool)
}

type WatchSnapshot struct {
	Jobs           map[string]WatchedJob
	Pods           []Pod
	PodChanges     map[string]time.Time
	PodsListedAt   time.Time
	PodsObservedAt time.Time
}

type WatchedJob struct {
	Job
	At time.Time
}

func (s WatchSnapshot) podTime(jobUID string) time.Time {
	if at := s.PodChanges[jobUID]; at.After(s.PodsListedAt) {
		return at
	}
	return s.PodsListedAt
}

func (m *Manager) reconcileWatchedJob(ctx context.Context, t *Task, round *reconciliationRound) (bool, error) {
	cached, found := round.watch.Jobs[t.JobName]
	if !found || t.JobUID == "" || !ownsJob(*t, cached.Job) ||
		t.Reason == "JOB_MISSING" || t.Reason == "JOB_NAME_CONFLICT" {
		return m.confirmWatchedJobLive(ctx, t)
	}
	at := round.watch.podTime(cached.UID)
	if cached.Status.Terminal() && cached.At.After(at) {
		at = cached.At
	}
	if t.ObservedAt != nil && !at.After(*t.ObservedAt) {
		if cached.Status.Terminal() {
			return m.confirmWatchedJobLive(ctx, t)
		}
		return false, errObservationDeferred
	}
	if cached.Status.Terminal() {
		return m.reconcileJobResult(ctx, t, cached.Job, round)
	}
	candidate := *t
	observe(&candidate, cached.Job, round.pods.byJob[t.JobUID], at)
	// A watch can deliver an earlier Pod state after a live observation from
	// this or another process. Confirm backwards transitions using live data.
	if observationProgress(candidate) < observationProgress(*t) ||
		(t.Node != "" && candidate.Node != t.Node) ||
		(t.StartedAt != nil && (candidate.StartedAt == nil || !candidate.StartedAt.Equal(*t.StartedAt))) {
		return m.confirmWatchedJobLive(ctx, t)
	}
	*t = candidate
	return true, nil
}

func (m *Manager) confirmWatchedJobLive(ctx context.Context, t *Task) (bool, error) {
	if _, err := m.verifyCluster(ctx, clusterTimeout); err != nil {
		return false, err
	}
	return m.reconcileLiveJob(ctx, t, nil)
}

func observationProgress(t Task) int {
	switch {
	case t.Phase == Finishing:
		return 3
	case t.Status == Running:
		return 2
	case t.Phase == Starting:
		return 1
	default:
		return 0
	}
}
