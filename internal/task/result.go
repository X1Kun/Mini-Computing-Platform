package task

import (
	"context"
	"log/slog"
	"time"
)

type terminalObservation struct {
	task   Task
	job    Job
	node   string
	worker *Pod
	at     time.Time
}

func (m *Manager) reconcileJobResult(ctx context.Context, t *Task, job Job, round *reconciliationRound) (bool, error) {
	result := terminalObservation{task: *t, job: job}
	if round != nil && round.pods.err == nil {
		podAt := round.pods.startedAt
		if round.watch != nil {
			podAt = round.watch.podTime(job.UID)
			result.at = round.watch.Jobs[job.Name].At
			if podAt.After(result.at) {
				result.at = podAt
			}
		}
		if t.ObservedAt == nil || !t.ObservedAt.After(podAt) {
			result.observePods(round.pods.byJob[job.UID])
		}
	}
	if result.worker == nil || result.worker.StartedAt == nil || !exitMatchesJob(result.worker, job) {
		if round != nil {
			round.terminalJobs = append(round.terminalJobs, result)
			return false, errObservationDeferred
		}
		// Leave time to archive the verified Job even if the live read times out.
		budget := clusterTimeout / 2
		if deadline, ok := ctx.Deadline(); ok {
			budget = min(budget, time.Until(deadline)/2)
		}
		read, cancel := context.WithTimeout(ctx, budget)
		pods, err := m.cluster.Pods(read, job.UID)
		cancel()
		if err == nil {
			result.observePods(pods)
		}
	}
	*t = result.archivedTask()
	return true, nil
}

func (m *Manager) archiveTerminalJobs(ctx context.Context, results []terminalObservation, canReadPods bool, stillCurrent func() bool) (retry []string) {
	if len(results) == 0 {
		return nil
	}
	var fresh podSnapshot
	if canReadPods {
		read, cancel := context.WithTimeout(ctx, clusterTimeout/2)
		fresh = m.readPodSnapshot(read)
		cancel()
	}
	for _, result := range results {
		if stillCurrent != nil && !stillCurrent() {
			retry = append(retry, result.task.ID)
			continue
		}
		result.observePods(fresh.byJob[result.job.UID])
		write, cancel := context.WithTimeout(ctx, clusterTimeout)
		// A competing row update takes precedence. The next round re-reads the task.
		updated, err := m.store.Update(write, result.archivedTask())
		cancel()
		if err != nil || !updated {
			retry = append(retry, result.task.ID)
		}
		if err != nil && ctx.Err() == nil {
			slog.Warn("terminal Job archival deferred", "task_id", result.task.ID, "error", err)
		}
	}
	return retry
}

func (r *terminalObservation) observePods(pods []Pod) {
	node, worker := resultPodDetails(pods, r.job)
	if worker != nil && (r.worker == nil || workerDetailsRank(worker, r.job) >= workerDetailsRank(r.worker, r.job)) {
		if r.worker != nil && r.worker.Name == worker.Name && worker.StartedAt == nil {
			combined := *worker
			combined.StartedAt = r.worker.StartedAt
			worker = &combined
		}
		r.worker = worker
	}
	switch {
	case r.worker != nil && r.worker.Node != "":
		r.node = r.worker.Node
	case node != "":
		r.node = node
	}
}

func (r terminalObservation) archivedTask() Task {
	t, job := r.task, r.job
	reason, message := "", ""
	if t.Phase == Finishing && t.ExitCode != nil {
		reason, message = t.Reason, t.Message
	}
	if r.node != "" {
		t.Node = r.node
	}
	if worker := r.worker; worker != nil {
		if worker.ExitCode != nil {
			t.ExitCode = worker.ExitCode
			reason, message = worker.Reason, worker.Message
		}
		if worker.StartedAt != nil {
			t.StartedAt = worker.StartedAt
		}
	}
	if job.Reason != "" {
		reason = job.Reason
	}
	if job.Message != "" {
		message = job.Message
	}

	now := r.at
	if now.IsZero() {
		now = time.Now().UTC()
	}
	t.Status, t.Phase, t.Reason, t.Message = job.Status, "", reason, message
	t.ObservedAt, t.FinishedAt = &now, job.FinishedAt
	if t.FinishedAt == nil {
		t.FinishedAt = &now
	}
	return t
}

func resultPodDetails(pods []Pod, job Job) (node string, worker *Pod) {
	for i := range pods {
		pod := &pods[i]
		if pod.JobUID != job.UID {
			continue
		}
		if node == "" {
			node = pod.Node
		}
		if pod.ExitCode == nil && pod.StartedAt == nil {
			continue
		}
		if worker == nil || workerDetailsRank(pod, job) > workerDetailsRank(worker, job) {
			worker = pod
		}
	}
	return node, worker
}

func workerDetailsRank(pod *Pod, job Job) int {
	rank := 0
	if pod.ExitCode != nil {
		rank += 2
	}
	if exitMatchesJob(pod, job) {
		rank += 2
	}
	if pod.StartedAt != nil {
		rank++
	}
	return rank
}

func exitMatchesJob(pod *Pod, job Job) bool {
	return pod.ExitCode != nil && ((*pod.ExitCode == 0) == (job.Status == Completed))
}
