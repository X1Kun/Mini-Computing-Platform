# Requirements for the Informer Reconciliation Experiment

Evaluate whether watching Jobs and Pods reduces Kubernetes API reads and shortens the time for task changes to appear in the overview. The candidate runs inside the existing Go API process. Compare it against the current two-second polling loop using the same workload on kind. [Platform design](../../design.md#43-任务档案归档与断电恢复) · [Recorded polling measurements](../../docs/kind-api-read-latency.md#共享-pod-观测复测) · [Cross-instance baseline](../2026-12-10-cross-instance-recovery/requirements.md)

## Functional requirements

1. Keep polling as the default and provide an explicit way to select the experimental mode. Both modes use the same HTTP contract, SQLite schema, namespace binding, Job identities, and `gpu-binpack` settings. SQLite commit remains the acceptance point for submission and cancellation.
2. Watch Jobs and Pods in the bound task namespace. Use platform Job ownership to associate changes with a persisted task ID. Ordinary observation uses the latest synchronized cache state. Duplicate notifications for a task share one pending queue entry per process. If the task changes while being processed, it is eligible for another pass.
3. Preserve the existing live checks for Job creation, first UID confirmation, cancellation, early completion, unexpected Job absence, and terminal details as needed. Job ownership and SQLite row-version checks continue to protect writes. A cache miss alone cannot authorize Job creation, report `JOB_MISSING`, or confirm that a canceled task has no active Pods.
4. Recover from SQLite at startup and through a low-frequency live sweep. An accepted task with no Job must progress even when there is no Kubernetes event to enqueue it. Retain the task and Job identities, first cancellation timestamp, and any previously archived terminal result across retries and restarts.
5. Keep overview GPU accounting based on owned, bound, nonterminal Pods, including those terminating. Continue checking node availability when there are no Job or Pod changes. Preserve the last trustworthy overview with its original observation time when freshness cannot be established. Show `unknown` before the first trustworthy sample and `stale` when an existing sample becomes untrusted. Resume live publication after the original namespace UID and current observations have been verified.

## Acceptance criteria

| Scenario | Observable result |
| --- | --- |
| Duplicate events and an event during reconciliation | Multiple notifications for one task produce one pending key per process. A notification during processing causes a later pass, which observes the latest state. SQLite retains one task, one Job identity, and an immutable archived terminal result. |
| Invalid ownership and out-of-order observations | A foreign Pod or same-name Job with the wrong UID cannot modify the task or contribute GPUs. A delayed event cannot overwrite a newer task observation or archived result. A delete notification can prompt rechecking the task without authorizing a replacement Job. |
| Restart with an accepted intent | A committed submission with no Job progresses under its original task ID and Job name after restart or a safety sweep. A pending cancellation resumes for the original Job UID, reuses its first request timestamp, and reaches `CANCELED` only after the existing live checks pass. |
| Initial sync, watch interruption, and reconnect | The overview uses `unknown` or retains its previous values as `stale` while fresh observations are unavailable. Changes made during interruption are reflected after relist or live recovery. A namespace UID mismatch blocks cluster mutations even if a cache still contains old Jobs or Pods. |
| Terminating Pod and node availability | A bound terminating Pod still contributes its requested GPUs even if the Job has reached a terminal condition. Its allocation is released after the Pod terminates or disappears. The node availability indication updates even when Job and Pod objects have not changed. |
| Real kind workload and failover | With 12 simultaneous single-GPU submissions, both modes reach 6 running and 6 unschedulable tasks, using 4 GPUs on A and 2 on B. Rerun same-key replay, accepted-intent takeover, and the 4/2/1 handoff in the candidate mode. For the handoff, wait for 4 GPUs on A, then 2 on B, then the waiting 1-GPU Pod. Compare that Pod's UID before and after capacity is released. |

## Experiment outcome

For each mode, report time to the first live overview, steady Kubernetes reads per minute by resource and verb, and P50 and P95 delay from a Kubernetes transition to the corresponding API overview state. Report informer synchronization time separately. Include initial reads, watch connection attempts and retries, and safety-sweep overhead in the appropriate measurement windows. Report stalled transitions, stale periods, and sample counts alongside latency.

Compare repeated paired runs under matched conditions. Recommend adoption only if correctness checks pass, steady read reductions are repeatable, and transition latency has no material regression at the observer's measurement resolution. Keep polling as the default for this milestone. The experiment runs inside the existing API with same-host SQLite. An independent Controller, CRD, scheduler changes, and a default-mode rollout are outside its scope.
