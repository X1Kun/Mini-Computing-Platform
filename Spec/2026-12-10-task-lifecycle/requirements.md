# Requirements for Task Completion and Cancellation

Extend the existing GPU task console so users can finish a running task early or cancel an unfinished task. Both actions must let Kubernetes release capacity and schedule waiting Pods. [Project requirements](../../task.md) · [Lifecycle design](../../design.md#44-完成取消与状态展示) · [Submission baseline](../2026-12-07-gpu-task-submission/requirements.md)

## Functional requirements

1. Add `POST /api/tasks/{id}/complete` for the running worker of a verified platform Job. The server sends the fixed completion signal to the `worker` container. The task becomes `COMPLETED` after Kubernetes reports Job completion and the platform records that result. A worker that exits before the Job result is confirmed stays in `FINISHING` until reconciliation completes.
2. Add `POST /api/tasks/{id}/cancel` for any nonterminal task, including `SUBMITTING`, queued, starting, running, and finishing tasks. Persist `cancel_requested_at` before any Kubernetes write. Show `CANCELING` while cancellation is pending and preserve the first request time across retries and API restarts.
3. If Job creation was never attempted, archive the task as `CANCELED` without creating a Job. Otherwise suspend the matching Job. If creation was attempted, the Job was never confirmed, and the original name is absent, create a suspended Job with the same name and task annotation to reserve it. If a previously confirmed Job is missing, keep `CANCELING` and report `JOB_MISSING`. Preserve Job ownership and retain platform Jobs for the designated cluster lifetime. [Kubernetes Job suspension](https://kubernetes.io/docs/concepts/workloads/controllers/job/#suspending-a-job)
4. For tasks with a Job, record `CANCELED` after the Job reports `Suspended=True` or a terminal condition and a successful Pod read confirms all Pods owned by that Job UID are terminal or gone. Bound Pods still terminating count toward platform GPU allocation. SQLite decides races between cancellation and completion. A terminal result committed first stays final. If the cancellation request commits first, any later Job result serves as evidence that execution stopped.
5. Keep history and action outcomes visible in the overview. Show an early-completion action for a running worker and a cancellation action for eligible nonterminal tasks. Refresh after actions, show `CANCELING` and `CANCELED`, and keep the worker's `FINISHING` phase labeled 「进行中」. Keep outcomes visible after API restart.

## HTTP outcomes

Both endpoints identify the action by task ID. Success responses include the task. Known conflicts return the existing structured error format.

| Situation | Complete | Cancel |
| --- | --- | --- |
| Eligible action is accepted | `202` when the completion signal is sent or the worker has already exited successfully and Job confirmation is pending. | `202` after committing cancellation intent or when cancellation is already in progress. |
| Matching terminal state | `200` when already `COMPLETED`. | `200` when already `CANCELED`. |
| Ineligible task state | `409/TASK_STATE_CONFLICT` for a queued, starting, canceling, canceled, or failed task. | `409/TASK_STATE_CONFLICT` for a completed or failed task. |
| Unknown task ID | `404`. | `404`. |
| Namespace UID differs from the recorded binding | `409/CLUSTER_MISMATCH` when a new signal would be needed. | Accept cancellation in SQLite and defer suspension until the original namespace is verified. |
| Result cannot be safely confirmed | Retryable `503` when temporary errors prevent confirming the worker or signal. | Retryable `503` when SQLite acceptance cannot be confirmed. If SQLite accepts the request while Kubernetes is unavailable, return `202`. |

If the worker exits during the completion request, recheck the task and Kubernetes observations before returning an outcome.

## Acceptance criteria

1. Run the 4/2/1 GPU flow twice through the API. Each time wait for 4 GPUs on A and 2 GPUs on B to be running before submitting the 1-GPU task. Observe that its original Pod is unbound with `Unschedulable`. Trigger early completion in one run and cancel the running 4-GPU task in the other. Verify that the same waiting Pod UID runs on A while B remains occupied, and that the first task is recorded as `COMPLETED` or `CANCELED` respectively.
2. Repeat completion and cancellation requests, including after their matching terminal states. Check the status codes, original task and Job identity, and resource accounting. Cover cancellation of a queued task, including a Job confirmed before its Pod exists, and both actions against unknown task IDs.
3. Inject cancellation before any Create, after a Create with unknown outcome, and after cancellation has been recorded but before Kubernetes is updated. Verify no execution is created by the first case, a late Create cannot start a new run after cancellation settles, and API restart resumes cancellation from SQLite. Repeat controlled cases with a terminating Pod and a race between completion and cancellation.
4. Open a representative existing SQLite database with the updated API. Verify that task IDs, submission keys, Job links, and terminal history remain available. Verify that the browser shows both actions, their eligibility, and the final state by task ID.

## Milestone boundary

This milestone covers the task actions and their single-service recovery. Cross-instance experiments and real worker-node failure tests belong to the next planned change. The final clean-environment handoff remains a separate documentation change. [Development stages](../../design.md#6-开发阶段)
