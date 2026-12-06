# Implementation Plan for the kind Simulated GPU Cluster

Build the local kind setup and prove the 4/2/1 GPU sequence against the standard Kubernetes Job controller and scheduler. The example Job and smoke test provide a cluster-only way to verify the infrastructure before the application is developed. [Requirements](requirements.md) · [Platform design](../../design.md)

## Cluster configuration

- Use the cluster name `mini-ai` and the task namespace `mini-ai-tasks`. Keep the topology in `config/kind/cluster.yaml` and the namespace in `config/kind/namespace.yaml`.
- Configure one control-plane node and two workers. Label the workers `demo.example.com/gpu-node=a` and `demo.example.com/gpu-node=b`. Resolve the actual Kubernetes node names from these labels before applying the capacity values. [kind node configuration](https://kind.sigs.k8s.io/docs/user/configuration/#extra-labels)
- Choose a kind release and a matching `kindest/node` image from the release notes during implementation. Pin the node image by digest and record the verified kind, Kubernetes, Docker, and `kubectl` versions in the README. [kind releases](https://github.com/kubernetes-sigs/kind/releases)

## Setup and teardown

1. Implement `scripts/kind/up.sh` to create or reuse `mini-ai`. Use the explicit context `kind-mini-ai` for every `kubectl` command. Verify the expected topology and unique worker labels, wait for both workers to be ready, and apply the namespace manifest.
2. Patch each worker's Node `status` subresource with `kubectl patch --subresource=status --type=json`. Set `/status/capacity/demo.example.com~1gpu` to the assigned integer quantity encoded as a string. Poll `status.allocatable` until both workers report the expected values. On timeout, print the expected and observed capacity and allocatable values. [Advertising extended resources](https://kubernetes.io/docs/tasks/administer-cluster/extended-resource-node/) · [kubectl patch](https://kubernetes.io/docs/reference/kubectl/generated/kubectl_patch/)
3. Implement `scripts/kind/down.sh` to delete the named local kind cluster. Verify that setup is repeatable and that teardown removes the named cluster.

## Example Job and smoke test

1. Add `config/kind/gpu-job.yaml` as a standalone 4-GPU example based on the worker in the platform design. Use a single completion, parallelism of one, `backoffLimit: 0`, and `restartPolicy: Never`. Set the GPU request and limit to the same integer and expose the worker duration through `SIM_DURATION_SECONDS`. Leave node selection to the scheduler. [Kubernetes Job](https://kubernetes.io/docs/concepts/workloads/controllers/job/) · [Extended resource requests](https://kubernetes.io/docs/concepts/configuration/manage-resources-containers/#consuming-extended-resources)
2. Implement `scripts/kind/smoke.sh` using the example Job as the basis for all three submissions. Use unique names per run. Start from a cluster with free simulated GPU capacity. Set the 4-GPU worker duration long enough to observe the queued Pod, and set the 2-GPU worker duration longer so B remains occupied during the handoff.
3. Submit the Jobs in the order 4, 2, then 1. Poll Job-owned Pods for the expected node, worker container state, and `PodScheduled` conditions. Use bounded waits for each transition. After observing the 1-GPU Pod waiting, record its UID. Wait for the 4-GPU Job's `Complete=True` condition, then verify that the recorded Pod UID is running on A while the 2-GPU worker remains running on B.
4. On failure, report the failed transition and show the relevant Jobs, Pods, and scheduling events. Scope fixture cleanup to the Jobs created by that smoke test run.

## Development and verification order

1. Implement the topology and lifecycle scripts first. Verify setup from a clean cluster and repeat setup before adding the workload checks.
2. Run the standalone example Job against kind, then implement and run the automated smoke test. Use the logs to confirm the order of placement, waiting, completion, and reuse.
3. Update the README with prerequisites and the three lifecycle commands below. Follow those instructions from a clean cluster and record the versions, commands, and observed results in the pull request.

```bash
./scripts/kind/up.sh
./scripts/kind/smoke.sh
./scripts/kind/down.sh
```
