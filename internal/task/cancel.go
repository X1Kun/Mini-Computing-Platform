package task

import (
	"context"
	"errors"
	"fmt"
	"time"
)

// Cancel reports acceptance even if immediate reconciliation finishes the task.
func (m *Manager) Cancel(ctx context.Context, id string) (result Task, accepted bool, err error) {
	t, err := m.store.RequestCancel(ctx, id, time.Now().UTC())
	if err != nil || t.Status == Canceled {
		return t, false, err
	}
	return m.reconcileAcceptedTask(ctx, t), true, nil
}

func (m *Manager) reconcileCancellation(ctx context.Context, t *Task) (bool, error) {
	if !t.CreateAttempted {
		archiveCancellation(t)
		return true, nil
	}
	if _, err := m.verifyCluster(ctx, clusterTimeout); err != nil {
		return false, err
	}

	job, err := m.cluster.GetJob(ctx, t.JobName)
	if errors.Is(err, ErrJobNotFound) {
		if t.JobUID != "" {
			t.Reason, t.Message = "JOB_MISSING", "The previously confirmed Job could not be found."
			return true, nil
		}
		job, err = m.reserveCanceledJobName(ctx, *t)
	}
	if err != nil {
		return false, err
	}
	if !ownsJob(*t, job) {
		markJobConflict(t)
		return true, nil
	}
	if t.JobUID == "" {
		updated, err := m.confirmJob(ctx, t, job)
		if err != nil || !updated {
			return false, err
		}
	}
	t.Reason, t.Message = "", ""

	if !job.Status.Terminal() && !job.SuspendRequested {
		job, err = m.cluster.SuspendJob(ctx, job)
		if errors.Is(err, ErrJobChanged) {
			return false, nil // Re-read the Job and verify its identity before retrying.
		}
		if err != nil {
			return false, err
		}
		if !ownsJob(*t, job) {
			markJobConflict(t)
			return true, nil
		}
	}
	if !job.Status.Terminal() && !(job.SuspendRequested && job.Suspended) {
		return true, nil
	}
	pods, err := m.cluster.Pods(ctx, job.UID)
	if err != nil {
		return false, err
	}
	for _, pod := range pods {
		if pod.JobUID == job.UID && !pod.Terminal {
			return true, nil
		}
	}
	archiveCancellation(t)
	return true, nil
}

func (m *Manager) reserveCanceledJobName(ctx context.Context, t Task) (Job, error) {
	job, err := m.cluster.CreateSuspendedJob(ctx, t)
	if err == nil {
		return job, nil
	}
	// A normal Create can win the same name, even after its caller times out.
	job, lookupErr := m.cluster.GetJob(ctx, t.JobName)
	if lookupErr != nil {
		return Job{}, fmt.Errorf("reserve Job name: %w", errors.Join(err, lookupErr))
	}
	return job, nil
}

func archiveCancellation(t *Task) {
	now := time.Now().UTC()
	t.Status, t.Phase, t.Reason, t.Message = Canceled, "", "", ""
	t.FinishedAt, t.ObservedAt = &now, &now
}
