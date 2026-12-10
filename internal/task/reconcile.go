package task

import (
	"context"
	"errors"
	"log/slog"
	"time"
)

func (m *Manager) reconcileAcceptedTask(ctx context.Context, saved Task) Task {
	attempt, cancel := context.WithTimeout(ctx, immediateTimeout)
	defer cancel()
	current, err := m.reconcileTask(attempt, saved.ID)
	if err == nil {
		return current
	}
	slog.Warn("immediate reconciliation deferred", "task_id", saved.ID, "error", err)
	// SQLite already accepted the task. Keep its durable identity if the immediate attempt fails.
	if latest, readErr := m.store.Get(ctx, saved.ID); readErr == nil {
		return latest
	}
	return saved
}

func (m *Manager) reconcileTask(ctx context.Context, id string) (Task, error) {
	for ctx.Err() == nil {
		t, err := m.store.Get(ctx, id)
		if err != nil || t.Status.Terminal() {
			return t, err
		}

		readyToSave, err := m.reconcileJob(ctx, &t)
		if err != nil {
			return t, err
		}
		if !readyToSave {
			continue
		}

		updated, err := m.store.Update(ctx, t)
		if err != nil {
			return t, err
		}
		if updated {
			t.Version++
			return t, nil
		}
	}
	return Task{}, ctx.Err()
}

// A false result without an error asks the caller to reload a changed task.
func (m *Manager) reconcileJob(ctx context.Context, t *Task) (readyToSave bool, err error) {
	job, err := m.cluster.GetJob(ctx, t.JobName)
	switch {
	case err == nil:
		return m.observeExistingJob(ctx, t, job)
	case !errors.Is(err, ErrJobNotFound):
		return false, err
	case t.JobUID != "":
		t.Reason, t.Message = "JOB_MISSING", "The previously confirmed Job could not be found."
		return true, nil
	default:
		return m.createUnconfirmedJob(ctx, t)
	}
}

func (m *Manager) observeExistingJob(ctx context.Context, t *Task, job Job) (bool, error) {
	if !ownsJob(*t, job) {
		t.Reason, t.Message = "JOB_NAME_CONFLICT", "The Job's task annotation or UID does not match this task."
		return true, nil
	}
	if t.JobUID == "" {
		t.JobUID = job.UID
		now := time.Now().UTC()
		t.JobConfirmedAt = &now
		t.Phase, t.Reason, t.Message = "", "", ""
		// Persist confirmed identity even if reading Pods subsequently fails.
		updated, err := m.store.Update(ctx, *t)
		if err != nil || !updated {
			return false, err
		}
		t.Version++
	}

	pods, err := m.cluster.Pods(ctx, job.UID)
	if err != nil && !job.Status.Terminal() {
		return false, err
	}
	observe(t, job, pods, time.Now().UTC())
	return true, nil
}

func (m *Manager) createUnconfirmedJob(ctx context.Context, t *Task) (bool, error) {
	if _, err := m.verifyCluster(ctx, clusterTimeout); err != nil {
		return false, err
	}
	firstAttempt := !t.CreateAttempted
	t.CreateAttempted = true
	updated, err := m.store.Update(ctx, *t)
	if err != nil || !updated {
		return false, err
	}
	t.Version++

	job, err := m.cluster.CreateJob(ctx, *t)
	if err != nil && firstAttempt && errors.Is(err, ErrJobRejected) {
		now := time.Now().UTC()
		t.Status, t.Phase, t.Reason, t.Message = Failed, "", "JOB_REJECTED", err.Error()
		t.FinishedAt, t.ObservedAt = &now, &now
		return true, nil
	}
	// A time-out or AlreadyExists can hide a successful create.
	if err != nil {
		lookup, getErr := m.cluster.GetJob(ctx, t.JobName)
		if getErr != nil {
			if ctx.Err() != nil {
				return false, ctx.Err()
			}
			t.Reason, t.Message = "JOB_CREATE_UNCONFIRMED", err.Error()
			return true, nil
		}
		job = lookup
	}
	if !ownsJob(*t, job) {
		t.Reason, t.Message = "JOB_NAME_CONFLICT", "The Job's task annotation or UID does not match this task."
		return true, nil
	}

	now := time.Now().UTC()
	t.JobUID, t.JobConfirmedAt = job.UID, &now
	observe(t, job, nil, now)
	return true, nil
}

func ownsJob(t Task, job Job) bool {
	return job.Name == t.JobName && job.TaskID == t.ID && job.UID != "" &&
		(t.JobUID == "" || t.JobUID == job.UID)
}

func observe(t *Task, job Job, pods []Pod, now time.Time) {
	wasFinishing := t.Phase == Finishing
	t.ObservedAt = &now
	t.Status, t.Phase, t.Reason, t.Message = Queued, "", "", ""
	bestRank := 0
	for _, pod := range pods {
		if pod.JobUID != job.UID {
			continue
		}
		rank := 1
		switch {
		case pod.Terminal || pod.ExitCode != nil:
			rank = 1
		case pod.WorkerRunning:
			rank = 4
		case pod.Node != "":
			rank = 3
		default:
			rank = 2
		}
		if rank <= bestRank {
			continue
		}
		bestRank = rank
		t.Node, t.Reason, t.Message = pod.Node, pod.Reason, pod.Message
		if pod.StartedAt != nil {
			t.StartedAt = pod.StartedAt
		}
		t.ExitCode = pod.ExitCode
		switch rank {
		case 1:
			t.Status = Running
			if !job.Status.Terminal() {
				t.Phase = Finishing
			}
		case 3:
			t.Phase = Starting
		case 4:
			t.Status = Running
		}
		if rank > 1 && pod.Terminating {
			t.Reason = "POD_TERMINATING"
		}
	}
	if bestRank == 0 && wasFinishing && !job.Status.Terminal() {
		t.Status, t.Phase = Running, Finishing
	}
	if job.Status.Terminal() {
		t.Status, t.Phase = job.Status, ""
		if job.Reason != "" {
			t.Reason = job.Reason
		}
		if job.Message != "" {
			t.Message = job.Message
		}
		t.FinishedAt = job.FinishedAt
		if t.FinishedAt == nil {
			t.FinishedAt = &now
		}
	}
}
