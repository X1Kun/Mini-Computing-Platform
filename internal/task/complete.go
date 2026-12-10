package task

import (
	"context"
	"errors"
	"fmt"
)

// Complete acknowledges the signal. Reconciliation archives the Job result.
func (m *Manager) Complete(ctx context.Context, id string) (result Task, accepted bool, err error) {
	t, podName, err := m.completionTarget(ctx, id)
	if err != nil || podName == "" {
		return t, err == nil && t.Status != Completed, err
	}

	signal, cancel := context.WithTimeout(ctx, immediateTimeout)
	t, err = m.store.Get(signal, id)
	if err == nil {
		err = completionEligibility(t)
	}
	if err != nil || t.Status == Completed {
		cancel()
		return t, false, err
	}
	signalErr := m.cluster.SignalCompletion(signal, podName)
	cancel()
	if signalErr == nil {
		return t, true, nil
	}

	// An exec error can race a natural exit or hide an accepted signal.
	t, podName, err = m.completionTarget(ctx, id)
	if err != nil {
		return t, false, err
	}
	if podName == "" {
		return t, t.Status != Completed, nil
	}
	return t, false, fmt.Errorf("worker completion signal could not be confirmed: %w", signalErr)
}

func completionEligibility(t Task) error {
	if t.Status == Completed {
		return nil
	}
	if t.Status != Running || t.CancelRequestedAt != nil {
		return ErrTaskStateConflict
	}
	return nil
}

// An empty pod name with no error means the worker has already exited successfully.
func (m *Manager) completionTarget(ctx context.Context, id string) (Task, string, error) {
	check, cancel := context.WithTimeout(ctx, clusterTimeout)
	defer cancel()
	t, err := m.store.Get(check, id)
	if err == nil {
		err = completionEligibility(t)
	}
	if err != nil || t.Status == Completed {
		return t, "", err
	}
	if _, err := m.verifyCluster(check, clusterTimeout); err != nil {
		return t, "", err
	}
	job, err := m.cluster.GetJob(check, t.JobName)
	if err != nil {
		return t, "", err
	}
	if !ownsJob(t, job) || t.JobUID == "" {
		return t, "", errors.New("worker Job ownership could not be confirmed")
	}
	if job.Status.Terminal() {
		current, err := m.reconcileTask(check, id, nil)
		if err != nil {
			return current, "", err
		}
		if current.Status == Completed {
			return current, "", nil
		}
		if err := completionEligibility(current); err != nil {
			return current, "", err
		}
		return current, "", errors.New("Job result could not be archived")
	}

	pods, err := m.cluster.Pods(check, job.UID)
	if err != nil {
		return t, "", err
	}
	for _, pod := range pods {
		if pod.JobUID == job.UID && !pod.Terminal && !pod.Terminating && pod.WorkerRunning && pod.Name != "" {
			return t, pod.Name, nil
		}
	}
	for _, pod := range pods {
		if pod.JobUID == job.UID && pod.ExitCode != nil && *pod.ExitCode == 0 {
			t.Phase = Finishing
			return t, "", nil
		}
	}
	return t, "", errors.New("running worker or successful exit could not be confirmed")
}
