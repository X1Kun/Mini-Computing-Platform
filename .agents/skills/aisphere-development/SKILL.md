---
name: aisphere-development
description: Implement or review AISphere changes using the repository's package layout, task lifecycle rules, test boundaries, and kind script conventions.
---

# AISphere Development

Read the active [Spec](../../../Spec/), [design](../../../design.md), and affected code. Keep the high-level flow easy to read from the normal entry point. Split a file when branches form a separate responsibility with a meaningful name.

## Code placement

| Location | Responsibility |
| --- | --- |
| `cmd/api/` | Flags, dependency wiring, lifecycle of the Go process, and HTTP server setup. |
| `internal/httpapi/` | Routes, request decoding, HTTP deadlines, and mapping domain outcomes to HTTP responses. |
| `internal/task/` | Task states, business interfaces, acceptance, reconciliation, and decisions about when to call adapters. Follow the current split among `manager.go`, `cluster.go`, `reconcile.go`, and `overview.go`. Place a new related lifecycle flow in a focused file when that keeps the entry points readable. |
| `internal/store/` | SQLite queries, transaction boundaries, row mapping, and the canonical `schema.sql`. Keep the latest schema in one file and preserve existing task records when changing it. |
| `internal/kube/` | client-go calls, typed Kubernetes objects, mapping to task observations, and transport error classification. |
| `web/src/` | React interaction and presentation. Keep HTTP transport and retry classification in the API client. Treat overview as the source of observed task state. |
| `config/kind/` | Declarative topology, namespace, worker template, and RBAC. |

## Task invariants

- Keep the handler-to-manager flow explicit. Reuse the business contracts in `internal/task` and keep implementation-specific types in their adapters.
- Persist submission and cancellation intent before Kubernetes writes. Run Kubernetes calls outside SQLite transactions. Use row version checks when saving competing observations and verify the Job annotation and UID before mutating an existing Job.
- Let Kubernetes schedule Pods and release GPU capacity. Derive allocated GPUs from the observed platform Pods, including bound Pods that are terminating.

## Tests and scripts

- Put package-level Go tests next to the implementation and Node tests next to the affected web module. Use temporary real SQLite files for persistence and controlled Kubernetes responses for error, timeout, or race cases.
- Put API-driven tests requiring real kind in `tests/integration/` with the `integration` build tag. Use bounded waits and test-owned namespaces. Keep test setup, action, and assertions in execution order. Reuse shared fixtures when several scenarios need the same setup.
- Keep cluster setup, infrastructure smoke testing, and teardown in `scripts/kind/up.sh`, `smoke.sh`, and `down.sh`. Put shared Shell operations in `common.sh` and substantial JSON-only checks in `jq/`. Keep helper functions above the script's execution flow, target an explicit Kubernetes context, and scope cleanup to test resources.
- Use the current [README verification commands](../../../README.md#验证应用和清理). Format Go with `gofmt`, use `bash -n` for edited Shell scripts, and run real kind verification when changing scheduling, worker lifecycle, or RBAC behavior. Record the commands and observed results with the change.
