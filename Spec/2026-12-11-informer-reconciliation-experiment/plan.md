# Implementation Plan for the Informer Reconciliation Experiment

Build an opt-in prototype in the existing API and compare it to polling with the same binary and kind fixtures. Keep results and an adoption recommendation as the deliverable. [Requirements](requirements.md) · [Existing kind verification](../../README.md#验证应用和清理)

## Implementation

1. Add a process-level `-reconcile-mode` selection in [`cmd/api`](../../cmd/api/main.go). Use `poll` as the default and `informer` for the experiment. Use the existing application context for watcher and queue shutdown. Keep the HTTP server and its persisted-history path available during initial cache synchronization.
2. Add namespace-scoped Job and Pod shared informers in [`internal/kube`](../../internal/kube/), using the pinned `client-go` version. Expose cache observations and change notifications through task-facing contracts. Resolve Jobs by the task annotation, saved name, and known UID. Resolve Pods by their controlling Job UID, including Pods with custom labels and delete tombstones. Handle unresolved owners by reconciling them when the Job appears or during the live sweep. Grant the experimental identity `list/watch` on Jobs and `watch` on Pods within the task namespace, alongside the current permissions. [Existing RBAC](../../config/kind/api-rbac.yaml) · [Kubernetes list and watch](https://kubernetes.io/docs/reference/using-api/api-concepts/#efficient-detection-of-changes)
3. Run a `client-go` rate-limiting workqueue in [`internal/task`](../../internal/task/), keyed by task ID. Event handlers enqueue keys and leave I/O to the worker. Start with one consumer draining bounded batches. Feed the latest persisted row and current cache observations into the existing task transition logic. On a row-version conflict, discard the losing observation and re-read. Rate-limit retries for transient errors. Retain live reads for request-path actions, first UID confirmation, and decisions based on object absence. Reuse owner checks and the shared live Pod fallback for terminal jobs within a batch. [Reconciliation](../../internal/task/reconcile.go) · [Terminal archival](../../internal/task/result.go)
4. Run a startup sweep and a periodic live audit using the existing reconciliation path. Start with a 30-second audit interval in the experiment and report it with the results. Keep node and namespace checks on the current two-second cadence. Detect list/watch failures separately from initial `HasSynced` and let `client-go` handle reconnect and relist. Treat an idle watch as normal. On known interruption, retain the last trustworthy overview and use live reads for recovery. Publish fresh cache-backed values only after validating the namespace UID and establishing current cache state. A successful live audit can supply a fresh live snapshot during cache recovery. Preserve the source observation time, especially during retries or when one cache is behind the other. [Cluster binding](../../internal/task/cluster.go) · [Overview](../../internal/task/overview.go)
5. Keep persisted compatibility. Run either mode on the current SQLite schema with the same task IDs, Job names and UIDs, durable cancellation intent, and terminal history. Keep the scheduler and worker template identical. Log the selected mode, degraded operation, and recovery for comparison. The queue is local to each process and SQLite remains responsible for cross-instance coordination.

## Controlled verification

Use real temporary SQLite files and controlled API observations for the following cases.

- Send repeated Job and Pod updates for one task before and during processing. Assert queue coalescing, a follow-up pass, and latest-state convergence. Cover delete tombstones, custom Pod labels, wrong Job ownership, and delayed observations.
- Fail initial LIST, disconnect WATCH, and simulate an expired resource version that requires relist. Change an object during interruption. Verify `unknown` or `stale`, preservation of the last snapshot timestamp, recovery after current observations are available, and a namespace UID mismatch blocking writes.
- Suppress events for a committed submission without a Job and for a pending cancellation, then exercise startup and periodic recovery. Confirm the original IDs and timestamps. Exercise a terminating bound Pod whose Job is already terminal and verify that GPU accounting is released when its Pod stops.

## Real kind comparison

1. Reuse the [kind integration fixtures](../../tests/integration/gpu_tasks_test.go) and the [two-process suite](../../tests/integration/cross_instance_test.go). For correctness, exercise 4/2/1 handoff, same-key replay, concurrent capacity checks, and submission and cancellation takeover with the candidate enabled. Use a restricted identity with the experimental watch permissions and test-owned namespaces.
2. For performance, run three paired trials on the same idle cluster, alternating the order of `poll` and `informer`. Use one API process per measured run, a fresh SQLite file and namespace, the same restricted permissions, the same worker image and duration, and the same submission and release sequence. Wait for a live overview and a stable 6-running/6-queued split from 12 single-GPU requests. Record a 60-second steady window before releasing worker capacity. Use a worker duration long enough to avoid exits during that window.
3. Count actual application requests at the Kubernetes client transport. Separate `GET`, `LIST`, and `WATCH` connection attempts by resource, including failed attempts, and count each watch connection once. Report initial synchronization separately. Include audits, reconnects, and fallback calls in the measured windows when they occur. Keep validation-client requests out of application request counts.
4. After the steady window, release occupied slots in a fixed sequence using the existing completion and cancellation APIs. Wait for each original worker to stop and one waiting worker to start before releasing the next slot. Keep a separate observer watching Kubernetes conditions and polling `GET /api/overview` at the same cadence in both modes, for example every 200 ms. Record the first observer receipt of each target Pod/Job transition and the first matching API observation, keyed by task ID. Report running and terminal samples separately. Report cases where the observer saw the API state first as ordering skew, and report timeouts separately from successful latency samples.
5. Report paired read rates, sample counts, P50/P95, startup cost, degraded periods, and a recommendation. Record the kind context and versions, process flags, exact commands, run order, and any invalid trials with reasons. Keep the old polling measurements as historical context.

## Verification and handoff

Run the Go race tests, static checks, and the kind suite with the candidate scenarios. Add the exact comparison invocation and measured results to the experiment record when it runs.

```bash
go test -race ./...
go vet -tags=integration ./...
./scripts/kind/up.sh
go test -tags=integration -count=1 -v ./tests/integration
```
