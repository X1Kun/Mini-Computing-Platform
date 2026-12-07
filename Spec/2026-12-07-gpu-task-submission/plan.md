# Implementation Plan for GPU Task Submission and Status

Build the first application path over the existing kind infrastructure. Store submission intent in SQLite, reconcile it with Kubernetes Jobs and Pods, and make the resulting state visible from both HTTP and a minimal React page. [Requirements](requirements.md) · [Platform design](../../design.md) · [Cluster README](../../README.md)

## Repository layout

Use the following paths for the application code and checks as they land.

```text
cmd/api/main.go                      # Go API entry point and dependency wiring
internal/httpapi/                    # HTTP handlers and response mapping
internal/task/                       # Task state, acceptance, and reconciliation
internal/store/                      # SQLite transactions and queries
internal/store/migrations/           # Versioned SQL schema and indexes
internal/kube/                       # client-go access and typed Job construction
web/src/                             # React form, task list, and API client
tests/integration/gpu_tasks_test.go  # API-driven checks against real kind
data/tasks.db                        # Default host-local runtime database
```

Place package-level Go tests next to the code they exercise. Keep the runtime database and its WAL and shared-memory files out of version control.

Keep `up.sh`, `down.sh`, and the cluster-only `smoke.sh` in `scripts/kind/`, with `common.sh` and the jq filters beside them. The application acceptance test lives in `tests/integration/` and uses the Go API to submit tasks. The kind scripts remain the setup, infrastructure verification, and teardown entry points. [Existing kind scripts](../../scripts/kind/)

## Host configuration and storage

1. Add a host-run Go API with configuration for the SQLite path, kubeconfig context, task namespace, actual worker Node names, expected capacities, GPU resource name, Job template path, worker image, and simulation duration. Document how to find the actual Node names from the labels created by kind. Use `data/tasks.db`, `mini-ai-tasks`, `demo.example.com/gpu`, capacities 4 and 2, and a positive integer duration defaulting to 60 seconds for local development.
2. Add a versioned SQLite schema for task records and the namespace binding. Generate a lowercase UUID for `task_id` when inserting a new task. Store the case-sensitive idempotency key in the demo scope, the fingerprint of the normalized name and GPU count, the Job namespace and stable name, the selected simulation duration, and the execution and result fields from the design. Enforce uniqueness for the scoped key and the namespace plus Job name. Configure WAL, `synchronous=FULL`, and `busy_timeout=5000` milliseconds as specified in the design.
3. Implement task acceptance in a short `BEGIN IMMEDIATE` transaction on a single database connection. Validate and normalize inputs before writing. Treat the commit as the acceptance point. Retry the whole transaction within the request budget on transient `SQLITE_BUSY`. Put Kubernetes reads and writes outside SQLite transactions.
4. Verify the namespace and expected Node capacities before first binding. Store the namespace UID on successful verification and guard subsequent cluster operations using that binding. Follow the design's distinct behavior for a temporary outage, a first unverified start, and a UID mismatch. Scope the API identity to the required Namespace and Node reads and Job and Pod access. The existing kind bootstrap continues to advertise node GPU capacity.

## Job creation and reconciliation

1. Load `config/kind/gpu-job.yaml` as the default template in `internal/kube/` and decode it into a typed `batchv1.Job`. Deep-copy the template for each persisted task. Set the namespace, stable Job name, task annotation, equal GPU request and limit, worker image, and `SIM_DURATION_SECONDS`. Reuse the worker command, its natural-exit behavior, and the single-Pod Job settings from the template. Leave placement to the scheduler. [Example Job](../../config/kind/gpu-job.yaml)
2. Before each permitted `Create`, conditionally mark the task row as attempted and advance its version. After the commit, create the Job or reconcile it by stable name. On `AlreadyExists` or an uncertain creation result, re-read and verify the task annotation and any previously confirmed UID before adopting the Job. Record `JOB_NAME_CONFLICT` and suspend writes to a mismatched object. Record `JOB_MISSING` and suspend creation if a previously confirmed Job disappears. Preserve the stable Job name and retain terminal Job objects as specified in the design.
3. Use one reconciliation path for immediate submission processing, startup scan, and periodic scans of nonterminal tasks. Associate Pods by the confirmed Job UID. Map scheduling, startup, running, and terminal observations to the task state. Archive terminal results with a row-version comparison. Apply `FAILED/JOB_REJECTED` only when the first creation attempt was definitively rejected and the persisted version confirms there is no competing or unresolved attempt.

## HTTP API and minimal React page

1. Wire `POST /api/tasks` to validation, acceptance, and a bounded immediate reconciliation attempt. Match the submission response table and the structured error body defined in the platform design. Build `GET /api/overview` from persisted task state and cluster observations so already accepted IDs and history remain readable when the cluster is unavailable.
2. Collect node allocation from Pods owned by verified platform Jobs. Count Pods after node binding, including Pods starting or terminating, until they enter `Succeeded` or `Failed` or disappear. Take the total allocatable GPUs from Node status, show node availability separately, and expose observation time with stale or unknown state when live reads fail.
3. Add a host-run React page with a name field, GPU count, submission feedback, and a task list with status, reason, and node. Generate one `Idempotency-Key` per logical form submission. Poll the overview every two seconds and refresh after acceptance. Retain the original submission payload and key for retryable `503` responses or ambiguous network failures. On `202`, use the returned task ID to find the accepted task in the overview.

## Development and verification order

1. Build the SQLite acceptance path and HTTP input validation first. Use a temporary real SQLite file to exercise commit, replay, key conflicts, case sensitivity, and error handling. Verify that the submission handler issues Kubernetes writes only after confirming SQLite acceptance.
2. Add the Job builder and reconciliation path. Use controlled Kubernetes responses and fault injection to exercise lost acknowledgements, restart recovery, ownership and UID checks, missing Jobs, and cluster outages. Verify a natural completion and a failed Job condition are archived correctly.
3. Connect the React page to the actual APIs. Confirm a browser submission can be tracked by task ID after a network retry and that an accepted `SUBMITTING` task appears while Job creation is pending.
4. Run `./scripts/kind/smoke.sh` to verify the infrastructure, then exercise the application with `go test -tags=integration ./tests/integration` on the real cluster. Submit tasks through HTTP and check the overview against Pod and Job observations. Configure a worker duration long enough to observe queuing and stagger the 4-GPU and 2-GPU submissions so B stays occupied through the handoff. Use bounded waits. Record the waiting Pod UID and compare it after placement. Use the dedicated test cluster for lifecycle cleanup so terminal Job retention is preserved during recovery checks.
5. Update the README as the application lands with the verified Go and Node.js versions, exact startup commands, a sample submission with an idempotency key, the API and UI checks, and teardown steps. Format Go with `gofmt` and record automated and real-kind verification results in the development pull request.
