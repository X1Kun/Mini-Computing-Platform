# Implementation Plan for Cross-Instance Task Idempotency and Recovery

Correct the lifecycle findings, then extend the tests to verify two API processes with a shared task database. Current coverage exercises the task lifecycle, single-service recovery, and 4/2/1 GPU handoff. The new checks will verify database contention and task ownership across independent API processes. [Requirements](requirements.md) · [Existing kind tests](../../tests/integration/gpu_tasks_test.go)

## Lifecycle corrections

1. In [the Kubernetes adapter](../../internal/kube/client.go), use a live namespace Pod list and select the requested Job's Pods by controller owner reference and UID. Use this owner-based lookup in [early completion](../../internal/task/complete.go), [cancellation](../../internal/task/cancel.go), and terminal metadata reads. Exercise a Pod with a custom label and the correct owner in the adapter tests, and cover the cancellation transition with a terminating Pod in the task tests.
2. In [reconciliation](../../internal/task/reconcile.go), use the shared snapshot on the ordinary path. When the Job is terminal and worker termination details are missing from that snapshot, run a bounded live lookup once before archiving. Use the Job condition for status, preserve previously recorded worker details if the lookup fails, and keep the last successful overview marked stale on a shared list failure. Add controlled tests for the transition between the shared list and Job read, for live read failure, and for steady-state list count.
3. In [the React task row](../../web/src/main.jsx), use the task ID, phase, and status to clear unresolved retry feedback once the task is terminal or cancellation is in progress. Verify with a controlled browser sequence that a retryable action response is followed by an overview that clears the prompt.

## Reuse the existing contracts

- Use the existing startup flags in [`cmd/api`](../../cmd/api/main.go). Start two copies of the same binary on separate loopback ports with the same database path, Kubernetes context, namespace, worker settings, and simulation duration. Exercise the existing [HTTP routes](../../internal/httpapi/handler.go).
- Use independent connections to one real temporary SQLite file. Reuse the [store's transactions](../../internal/store/sqlite.go), scoped key and Job name uniqueness, and conditional updates. Preserve compatibility with SQLite v4 and its persisted task IDs, fingerprints, namespace binding, Job UIDs, cancellation timestamps, and terminal history.
- Reuse the [manager's reconciliation](../../internal/task/reconcile.go) and [cancellation](../../internal/task/cancel.go) paths for both instances. Keep Kubernetes writes outside SQLite transactions and preserve the live namespace and Job ownership checks. Retain the platform Job for recovery and verify the outcome through the [Kubernetes adapter](../../internal/kube/client.go).

## Controlled failures

Extend the [task package tests](../../internal/task/manager_test.go) with two managers, independently opened stores, and shared controlled Kubernetes state. Reuse the existing fault wrappers and [action tests](../../internal/task/actions_test.go) where they can establish a precise failure point.

1. Hold the first instance after SQLite accepts a submission. Test recovery with the Job absent and with a successfully created Job whose UID has yet to be persisted. Verify the checkpoint through the database and Kubernetes observation before starting the second instance's reconciliation.
2. Pause the first instance's Create after its persisted attempt is confirmed. Let the second instance create the Job and archive a terminal result. Release the paused call and assert `AlreadyExists`, one Job UID, unchanged Pod identities, and unchanged terminal history.
3. Hold the first instance after cancellation intent commits and before suspension. Let the second instance advance the row. Check the first cancellation timestamp, recorded Job UID, and the terminal result after the controlled Pod observation confirms that execution stopped.

Coordinate the fault points with explicit test signals and bounded waits. Keep the fault controls in fixtures and use the same test data and retry rules for both instances.

## Real kind verification

1. Add the new scenarios under [`tests/integration/`](../../tests/integration/) with the `integration` build tag. Build `cmd/api` once for the suite and start each API as a test-owned child process. Reuse the worker discovery, idle checks, HTTP helpers, and test namespace cleanup. Wait for `cluster.state=live` from both overviews before releasing concurrent submissions or beginning a failure scenario. Stop the child processes before removing the test namespace.
2. Run the same-key and GPU capacity scenarios in separate fixtures. Use a common start signal for concurrent HTTP requests, a bounded retry window, and worker durations long enough to verify steady-state occupancy. Compare HTTP results to the shared SQLite file and actual Job and Pod objects.
3. Run submission and cancellation takeover in separate fixtures with distinct test-scoped identities for A and B. Reuse the [restricted account fixture](../../tests/integration/rbac_test.go). Temporarily withhold Job creation for both identities in the submission case. In the cancellation case, allow Job creation and withhold Job patch permission for both identities so the worker can start and the cancellation can remain pending. Verify the accepted row and the absent or unsuspended Job through the test's inspection client.
4. Force-stop only the A child process and observe its exit. Release the relevant write for the already-running B process and keep its original process identity through verification. Check that B's overview and original-key replay or repeated cancellation agree with the durable row and actual Job and Pod objects. Keep fault controls scoped to test resources.

## Verification and handoff

Run the controlled tests, frontend checks, and the kind suite. Keep the existing 4/2/1 handoff cases as regression coverage. Record the commands, HTTP status codes, task and Job identities, node allocations, and fault outcomes in the implementation review. Update the README with the verified cross-instance test command when the tests land.

```bash
go test -race ./...
go vet ./...
npm --prefix web test
npm --prefix web run build
./scripts/kind/up.sh
./scripts/kind/smoke.sh
go test -tags=integration -count=1 -v ./tests/integration
```
