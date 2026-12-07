# Requirements for GPU Task Submission and Status

Use the existing kind cluster to let a developer submit a simulated GPU task from a minimal React page, persist it in SQLite, and observe its execution through the Go API. This is the application milestone that follows the cluster-only scheduling test. [Project requirements](../../task.md) · [Platform design](../../design.md) · [Cluster milestone](../2026-12-06-kind-simulated-gpu-cluster/requirements.md)

## Functional requirements

1. Run the Go API and React development server on the host. Store SQLite on the host and use the existing `mini-ai` cluster, `mini-ai-tasks` namespace, and `demo.example.com/gpu` resource. On first binding, verify the namespace and the configured workers' allocatable GPU capacities, then persist the namespace UID. Recheck the UID on startup and after reconnecting.
2. Expose `POST /api/tasks` with `name`, `gpu_count`, and a required `Idempotency-Key` header. Trim only leading and trailing whitespace from the name and reject empty names. Accept only integer GPU counts from 1 through the configured maximum single-node capacity, which is 4 in kind. Accept case-sensitive ASCII idempotency keys matching `^[A-Za-z0-9._-]{1,128}$`.
3. Persist the task, request identity, stable `task-<task_id>` Job name, namespace, and server-configured simulation duration in SQLite before attempting a Kubernetes write. A replay with the same key and normalized parameters returns the original task. A replay with different parameters returns `409/IDEMPOTENCY_KEY_CONFLICT`. Database transactions end before Kubernetes calls begin.
4. Use `client-go` to create a Job whose single worker Pod requests the entire GPU allocation. The default scheduler chooses the node. Confirm Job ownership with the task annotation and persist the Kubernetes Job UID. Use the same task processing logic after submission, at startup, and during periodic reconciliation to confirm or retry work under the original Job name. Retain terminal Jobs in the dedicated namespace during the cluster lifetime.
5. Expose `GET /api/overview` with task IDs, status, phase, reasons, timestamps, node availability, each configured node's allocatable and platform-allocated GPUs, and the observation time. Show `QUEUED/SUBMITTING` before Job confirmation, `QUEUED` for an unbound Pod, and `QUEUED/STARTING` for a bound Pod whose worker has yet to start. Use worker container state for `RUNNING` and Job terminal conditions for `COMPLETED` and `FAILED`. Persist terminal results in SQLite.
6. Keep task history queryable when Kubernetes is unavailable. Mark the last successful cluster snapshot as stale, or show unknown when no snapshot is available. With a previously bound database, persist new submissions during a temporary outage and resume cluster operations after the original namespace is verified. During first verification or after a namespace UID mismatch, apply the submission behavior in the response table below. An already confirmed Job that goes missing remains associated with its original task. Report `JOB_MISSING` and pause automatic creation for that task.
7. Provide a minimal React form and task list backed by the two APIs. Refresh the overview periodically and after a submission is accepted. Preserve the idempotency key and original parameters when retrying a request with an unknown outcome. Show queued, starting, running, and terminal states with the available reason and node information.

| Submission outcome | Expected response |
| --- | --- |
| New task has a confirmed Job or an archived terminal result | `201` with the task ID and state. A definitive first creation rejection can be archived as `FAILED/JOB_REJECTED` under the conditions in the design. |
| New task has been persisted and Job confirmation is pending | `202` with the original task ID and `SUBMITTING` phase. |
| Same key and same parameters | `202` during `SUBMITTING`, otherwise `200`, both with the original task. |
| Invalid input or reusing a key with different parameters | `400` for invalid input or `409/IDEMPOTENCY_KEY_CONFLICT` for changed parameters. |
| SQLite acceptance cannot be confirmed | Retryable `503`. The client retries with the same key and parameters. |
| First cluster verification is pending or the namespace UID has changed | Retryable `503/CLUSTER_NOT_VERIFIED` or `409/CLUSTER_MISMATCH` for new tasks. Existing tasks remain queryable and their keys can be replayed. |

## Acceptance criteria

1. Start kind, the host Go API, and React using the documented commands. Submit a task in the browser and verify that its API response, SQLite row, Job annotation, and overview entry identify the same task. Verify the Job's GPU request and limit match the submitted count.
2. Through the API, submit a 4-GPU task and wait for `RUNNING` on A. Then submit a 2-GPU task and wait for `RUNNING` on B. Submit a 1-GPU task while both workers are running. Verify that the API reports `QUEUED` and the Pod is unbound with `PodScheduled=False` and reason `Unschedulable`. Let the 4-GPU task finish naturally and verify that the original waiting Pod UID starts on A while the 2-GPU task still runs on B. Verify the completed task is visible in the overview and the node allocation counts reflect currently bound platform Pods.
3. Replay a submission with the same key and parameters and verify one task ID, one SQLite row, and one Job. Reuse the key with different parameters and verify `409`. Submit keys that differ only in case and verify they identify separate tasks. Reject invalid input without creating a task or Job.
4. Inject failures after the SQLite commit and after successful Job creation but before recording confirmation. Restart the API against the same SQLite file and namespace, then verify that reconciliation converges on the original task ID and one Job. For an already created Job, verify that its UID is preserved. Confirm archived results remain queryable after restart.
5. Simulate an unavailable Kubernetes API and test a namespace UID mismatch. Verify the response table, stale or unknown overview data, and the resumption of pending work when the original cluster returns. Verify that an already confirmed Job reported missing is left for operator review. Exercise the distinction between an unavailable database, an accepted submission awaiting Job confirmation, and an unambiguous first Job rejection using controlled faults.
6. From a clean checkout, run the existing cluster smoke test and the new application checks. Record the setup, API and UI startup, test, and teardown commands and the verified tool versions in the README.

## Second milestone boundary

This milestone covers the submit-and-observe path, natural worker completion, and single-instance recovery of task submission and history. The next milestones cover manual completion, cancellation, cross-instance fault and concurrency experiments, and worker-node failure. [Development stages](../../design.md#6-开发阶段)
