# Implementation Plan for Task Completion and Cancellation

Implement both actions as part of the existing manager and overview flow. Reuse the current Job template, SQLite transaction helpers, and kind infrastructure. [Requirements](requirements.md) · [Platform design](../../design.md)

## Storage and state

1. Add `CANCELED`, `CANCELING`, and the optional cancellation timestamp to the task model and to the canonical [SQLite schema](../../internal/store/schema.sql). Extend the existing schema initialization with an in-transaction upgrade from version 3. Preserve task IDs, request fingerprints, idempotency keys, versions, cluster binding, Job identity, and terminal history. Keep the fresh database definition in `schema.sql`.
2. In [the store](../../internal/store/sqlite.go), add a conditional write for the first cancellation intent. Reuse row version checks and the bounded write helper. Classify matching canceled repeats, pending cancellations, terminal conflicts, and missing tasks from the persisted row. Ordinary Job creation and ordinary terminal updates must use conditions that reject a row with a newly accepted cancellation.
3. In [the task manager](../../internal/task/manager.go), keep the request flows in a focused lifecycle file and use the same reconciliation entry point for immediate action handling, periodic work, and startup. Process pending cancellation before normal Job observation. Let the SQLite-only cancellation branch finish even when cluster verification is unavailable. Gate Kubernetes mutations on the original namespace UID.

## Kubernetes operations and action handlers

1. In [the Kubernetes adapter](../../internal/kube/client.go), expose enough Job and Pod observations for ownership, worker state, and `Suspended=True` confirmation. Build suspended Jobs from the existing template and stable task identity. Update `spec.suspend` conditionally on the observed `resourceVersion`. On conflict, re-read and check the original annotation and UID before retrying. On an uncertain Create or `AlreadyExists`, reconcile the original name before deciding the next action. [Kubernetes conditional updates](https://kubernetes.io/docs/reference/using-api/api-concepts/#updates-to-existing-resources)
2. Verify that a matching Job owns the target Pod and that its `worker` container is running before sending the fixed `touch /tmp/complete` command via `pods/exec`. Check for an accepted cancellation before sending it. Reuse the existing worker marker behavior. If exec races an exit or returns an uncertain result, read the task, Job, and Pod again to classify the response. A successful exec is an acknowledgement of the signal. Final business state is archived by reconciliation. [Kubernetes exec](https://kubernetes.io/docs/reference/kubectl/generated/kubectl_exec/)
3. Add only the namespace-scoped Job write and `pods/exec` permissions needed by the actual client operations to [the API Role](../../config/kind/api-rbac.yaml). Verify the actions with the restricted account on the pinned kind cluster. Keep the permission choices tied to the actual transport and mutation methods used.
4. Wire both routes in [httpapi](../../internal/httpapi/handler.go) with bounded request contexts and the shared response mapping. Keep network calls outside SQLite transactions. Preserve submission replay while a task is canceling and after cancellation is archived.

## React overview

Add the action requests to [the web API client](../../web/src/api.js) and render the controls and action feedback in the task list. Disable conflicting controls for an in-flight action on the same row. Refresh the overview after an action and preserve the current polling interval. Show the server's conflict or retry outcome for the relevant task. Render cancellation progress and the terminal result from the returned task or overview.

## Development and verification order

1. Implement the storage upgrade and state transitions. Use real temporary SQLite files for version 3 compatibility, duplicate actions, state precedence, and lock errors. Use controlled Kubernetes responses for unknown Create outcomes, suspension conflicts, missing Jobs, and cancellation continuation after API restart.
2. Implement the client operations, routes, and React actions. Verify exact HTTP responses and the browser state for complete, cancel, and repeat. Exercise routing and request handling in the package that owns the behavior.
3. Extend [the kind integration suite](../../tests/integration/gpu_tasks_test.go) with one early-completion handoff and one cancellation handoff. Use isolated task namespaces, long test worker durations, and bounded waits. Compare the original waiting Pod UID after the handoff and confirm that node B is still occupied. Check action behavior after a duplicate request and terminal archive. Apply the scoped Role in an isolated fixture when verifying the restricted account.
4. Run the existing scheduling smoke test and the application suite on an idle kind cluster. Record the commands and results in the implementation review, and add any action-specific usage or permissions to the README as needed.

```bash
go test -race ./...
go vet ./...
npm --prefix web test
npm --prefix web run build
./scripts/kind/up.sh
./scripts/kind/smoke.sh
go test -tags=integration -count=1 -v ./tests/integration
```
