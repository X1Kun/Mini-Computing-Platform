# Requirements for the kind Simulated GPU Cluster

Provide a reproducible local Kubernetes environment that a developer can create, verify, and remove from the repository. Use the real Kubernetes scheduler to demonstrate GPU placement, queuing, and resource reuse with simulated GPU capacity. This is the infrastructure deliverable for the first development milestone. [Project requirements](../../task.md) · [Platform design](../../design.md)

## Functional requirements

1. Start one kind control-plane node and two worker nodes. Give the workers stable identities as `node-a` and `node-b` for verification and later application integration.
2. Advertise the integer extended resource `demo.example.com/gpu` on the workers. Node A provides 4 units, and node B provides 2 units. Report the cluster ready after both workers are `Ready`, their allocatable values match, and the dedicated task namespace exists.
3. Provide an example Kubernetes Job that requests simulated GPUs and exits successfully after a configurable interval. Each Job requests its entire GPU allocation in a single Pod. The default Kubernetes scheduler chooses the worker.
4. Provide a repeatable smoke test that verifies placement, waiting, and automatic scheduling when a running Job finishes.
5. Document the prerequisites and exact setup, test, and teardown commands in the repository README. A developer can repeat setup for the same local cluster and remove that cluster when finished.

## Acceptance criteria

1. From a clean local environment, run setup and verify that both workers are ready, A reports 4 allocatable units, B reports 2, and the task namespace is active. Run setup again and verify the same topology and capacity.
2. In the task namespace, submit a 4-GPU Job and wait for its worker container to run on A. Then submit a 2-GPU Job and wait for its worker container to run on B.
3. While both jobs are running, submit a 1-GPU Job. Its Pod stays unbound with `PodScheduled=False` and reason `Unschedulable`.
4. Let the 4-GPU Job finish naturally. Verify that the same waiting 1-GPU Pod starts on A without resubmission while the 2-GPU Job is still running on B.
5. Tear down the named kind cluster. A subsequent setup can recreate the same environment and rerun the smoke test.

## First milestone boundary

This Spec exercises scheduling through `kubectl` and simulated workers. Subsequent Specs use this cluster to implement the Go API, SQLite-backed tasks, and the React interface. Later acceptance tests cover application-driven completion, cancellation, and recovery.
