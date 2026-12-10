# Requirements for Cross-Instance Task Idempotency and Recovery

Verify that two Go API processes on one host can serve GPU tasks through the same SQLite file and kind task namespace. Concurrent requests must preserve task identity and GPU capacity. If one process stops, the other can resume accepted work from SQLite. This milestone also corrects terminal archival, Pod ownership checks for task actions, and outdated retry feedback. [Project requirements](../../task.md) · [Platform design](../../design.md#5-行为测试与实验) · [Task lifecycle baseline](../2026-12-10-task-lifecycle/requirements.md)

## Functional requirements

1. Run both processes on separate listen addresses with the same local SQLite file, cluster, task namespace, and worker configuration. Both processes verify the original namespace UID before writing to Kubernetes. The commit in SQLite is the acceptance point for task submission and cancellation. Each accepted task has one stable task ID and one stable Job name in the bound namespace.
2. Apply the existing submission rules across both processes. The first committed submission for a key fixes the normalized name and GPU count. Concurrent requests with the same key and parameters converge on the same task. The key remains case-sensitive. Once a Job is confirmed, both APIs use its original UID and task annotation to verify ownership.
3. Continue reconciliation from the shared database when one of two running processes stops. Restore pending Job creation and cancellation from the persisted intent. Keep a previously archived terminal result and its timestamp when work is replayed. For cancellation of an existing Job, confirm `Suspended=True`, `Complete=True`, or `Failed=True` and verify that all Pods owned by the Job UID are terminal or gone before archiving `CANCELED`.
4. Use the existing kind topology with 4 GPUs on A and 2 on B. Concurrent submission through both processes must respect these per-node limits. The scheduler binds the Pods, and each API derives platform GPU usage from its observations.

## Lifecycle corrections

1. Use the verified Job condition to archive `COMPLETED` or `FAILED`. If the shared Pod snapshot lacks the worker's termination details, read the Job's Pods live before archiving. Record the worker start time and exit code when available. On a failed or incomplete read, preserve known worker details and use the Job condition for the result. Terminal records use a Job or worker termination reason when available and clear earlier scheduling reasons.
2. For early completion, cancellation confirmation, and live reads during terminal archival, select Pods by their Job controller owner reference and the confirmed Job UID. Handle Pods whose templates define a manual selector and custom labels. Any owned nonterminal Pod keeps cancellation pending. Bound nonterminal Pods, including terminating Pods, continue to count toward GPU usage. Ordinary background observation continues to share one Pod list per round.
3. After a task action times out or returns a retryable error, show the retry prompt while its outcome is unresolved. Clear that prompt when the overview reports `CANCELING` or a terminal state for the same task. The status column displays the current phase or result.

## HTTP outcomes

| Scenario | Expected outcome |
| --- | --- |
| First submission for a key | `201` for a newly accepted task with a confirmed Job or a recorded terminal result. `202` while the accepted task is in `SUBMITTING` or `CANCELING`. |
| Same key and normalized parameters sent to either process | The original task ID. Return `202` in `SUBMITTING` or `CANCELING` and `200` for other persisted phases or terminal states. |
| Same key with different normalized parameters | `409/IDEMPOTENCY_KEY_CONFLICT` once the original submission has committed. |
| Submission times out or SQLite acceptance cannot be confirmed | On a timeout or retryable `503`, retry with the same key and original parameters. A confirmed acceptance or replay identifies the single persisted task. |
| Cancel a nonterminal task or repeat a cancellation in progress | `202` once the intent is durable. Preserve the first `cancel_requested_at` across both processes. A retryable `503` permits retrying the same task action. |
| Repeat cancellation after it settles | `200` with the original `CANCELED` task. For an already completed or failed task, return `409/TASK_STATE_CONFLICT`. |

## Acceptance criteria

1. With two API processes running against real kind, submit the same key and payload concurrently to both. Verify one SQLite row, one Kubernetes Job with the expected task annotation, and the same task ID from both APIs. Repeat with changed parameters and verify `409`. Submit two keys that differ only by case and verify distinct task IDs and Jobs.
2. In a fresh test namespace on an idle cluster, send 12 simultaneous 1-GPU submissions across the two API processes using distinct keys. Retry transient failures with the original keys. Before the first worker exits, verify 12 task records and 12 corresponding Jobs, 6 running tasks, and 6 queued tasks with unbound, `Unschedulable` Pods. Check that both APIs converge on 4 GPUs allocated on A and 2 on B and confirm the allocations against the bound Pods.
3. Verify the following recovery points with controlled failures. Inspect SQLite and Kubernetes observations before releasing each failure.

   | Failure point | Expected recovery |
   | --- | --- |
   | Submission committed before Job creation | The second instance finds the original `SUBMITTING` record and creates one Job under its saved name. Replaying the key returns the original task ID. |
   | Job created before its UID is written to SQLite | The second instance adopts that Job and records the original UID. The task and Job counts remain one each. |
   | An authorized Create arrives after the other instance archives the task | The retained Job causes the late Create to return `AlreadyExists`. The Job UID, associated Pod identities, and archived task result and finish time are preserved. |
   | Cancellation committed before the suspend request takes effect | The second instance resumes from the first cancellation timestamp, suspends the confirmed Job, and archives the same task after execution stops. |

4. With both API processes running and both overviews reporting a live cluster, run two real kind interruption scenarios with test-controlled writes. Wait for A to respond with `202` and confirm each checkpoint before stopping A abruptly. Process B keeps serving with the same process identity and resumes reconciliation when the test releases its writes.

   | Checkpoint before stopping A | Expected result from B |
   | --- | --- |
   | A commits submission, the row is in `SUBMITTING`, and the original Job name is absent | B creates one Job under the saved name. Original-key replay returns the same task ID. |
   | A commits cancellation, the row is in `CANCELING`, and the confirmed Job is unsuspended | B suspends the original Job and records `CANCELED` after Pod termination. The original task ID, Job UID, and first cancellation timestamp are preserved. A repeat returns `200`. |

5. Use a controlled sequence in which the shared list sees a running or pending worker, the Job then reaches a terminal condition, and a live Pod read contains the worker's termination details. Verify that the archived row has the expected status, start time, and exit code. Repeat with the live read failing after an exit code is already stored. Verify that the terminal Job outcome and the previously recorded exit code remain available.
6. Exercise a Job with a manual Pod selector and a Pod that has the correct owner reference and a custom label. Verify that early completion targets a running worker. For cancellation, confirm that a bound terminating Pod keeps the task in `CANCELING` and is counted in GPU usage. Then verify `CANCELED` and released capacity after that Pod becomes terminal or disappears.
7. Follow a retryable `503` from an action with an overview response for the same task. For cancellation, verify the retry prompt clears at `CANCELING`. For completion and cancellation, verify the prompt clears once the overview reports a terminal state and the row shows the current result.

## Milestone boundary

This milestone covers the lifecycle corrections and same-host API concurrency and recovery against the same local SQLite file and namespace. A subsequent milestone covers real worker-node failure and recovery. [Development stages](../../design.md#6-开发阶段)
