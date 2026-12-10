# Repository Guidelines

## Scope and Architecture

Read [task.md](task.md) for requirements and [design.md](design.md) for implementation decisions. The first release focuses on concurrency and recovery (A) and Kubernetes execution (C). React calls the Go API. The Go `manager` records tasks in SQLite and manages Kubernetes Jobs. `kube-scheduler` allocates GPUs.

## Project Skills

- Read [aisphere-specs](.agents/skills/aisphere-specs/SKILL.md) before drafting or revising a feature Spec.
- Read [aisphere-development](.agents/skills/aisphere-development/SKILL.md) before implementation or review work involving code placement, API behavior, tests, or kind scripts.

## Local Development

Run React and Go on the host. Keep SQLite on local persistent storage and use kind with two workers that advertise simulated GPUs. Record exact startup and test commands in `README.md` as implementation lands.

## Coding and Testing

Format Go with `gofmt`. Persist tasks and cancellation requests before calling Kubernetes. Keep Kubernetes calls outside SQLite transactions. Verify the 4/2/1 GPU flow by waiting for each of the first two tasks to run before submitting the next. Cover completion and cancellation, cross-instance idempotency, API restart, and node failure.

## Commits and Pull Requests

Use a feature branch and focused commits with imperative subjects. In each pull request, describe the behavior change and record the verification commands and results.
