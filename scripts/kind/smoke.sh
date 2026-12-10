#!/usr/bin/env bash
set -euo pipefail

source "$(dirname -- "${BASH_SOURCE[0]}")/common.sh"

verify_cluster() {
  local nodes=$1
  if ! nodes_have_expected_gpu <<< "$nodes"; then
    printf 'Workers must be Ready with %s and %s allocatable GPUs. Run up.sh first.\n' "$GPU_A" "$GPU_B" >&2
    show_gpu_nodes <<< "$nodes" >&2
    return 1
  fi
  kube wait --for=jsonpath='{.status.phase}'=Active "namespace/$TASK_NAMESPACE" --timeout=10s
}

load_worker_image() {
  local nodes=$1 job_template=$2
  local worker_image docker_driver_status worker_platform cached_platform

  worker_image=$(jq -er '.spec.template.spec.containers[] | select(.name == "worker") | .image' <<< "$job_template")
  docker_driver_status=$(docker info --format '{{json .DriverStatus}}')
  if jq -e 'any(.[]?; . == ["driver-type", "io.containerd.snapshotter.v1"])' >/dev/null <<< "$docker_driver_status"; then
    worker_platform=$(jq -er '
      [.items[].status.nodeInfo | .operatingSystem + "/" + .architecture] | unique
      | if length == 1 then .[0] else error("Expected both kind workers to use the same platform") end
    ' <<< "$nodes")
    cached_platform=$(docker image inspect --format '{{.Os}}/{{.Architecture}}' "$worker_image" 2>/dev/null) || cached_platform=''
    if [[ $cached_platform != "$worker_platform" ]]; then
      docker pull --platform "$worker_platform" "$worker_image"
    fi
    # Export a single platform so kind does not try to import missing layers for other platforms.
    (
      archive=$(mktemp)
      trap 'rm -f -- "$archive"' EXIT
      docker image save --platform "$worker_platform" --output "$archive" "$worker_image"
      kind load image-archive "$archive" --name "$CLUSTER_NAME" --nodes "$NODE_A,$NODE_B"
    )
  else
    if ! docker image inspect "$worker_image" >/dev/null 2>&1; then
      docker pull "$worker_image"
    fi
    kind load docker-image --name "$CLUSTER_NAME" --nodes "$NODE_A,$NODE_B" "$worker_image"
  fi
}

require_idle_gpus() {
  local pods gpu_pods

  # Other workloads may have requests in any namespace, even before scheduling.
  pods=$(kube get pods --all-namespaces -o json)
  gpu_pods=$(jq -r --arg resource "$GPU_RESOURCE" '
    .items[]
    | select(.status.phase != "Succeeded" and .status.phase != "Failed")
    | select(any((.spec.containers[]?, .spec.initContainers[]?);
        (.resources.requests[$resource] // .resources.limits[$resource] // "0") != "0"))
    | "\(.metadata.namespace)/\(.metadata.name)"
  ' <<< "$pods")
  if [[ -n $gpu_pods ]]; then
    printf 'Smoke test requires idle simulated GPUs. Active or waiting GPU Pods:\n%s\n' "$gpu_pods" >&2
    return 1
  fi
}

cleanup() {
  local status=$?
  if (( status != 0 )); then
    printf 'Smoke test failed while %s. Fixtures for %s:\n' "$stage" "$run_id" >&2
    task_kube get jobs,pods --selector "$selector" -o wide >&2 || true
    task_kube describe pods --selector "$selector" >&2 || true
  fi
  if ! task_kube delete jobs --selector "$selector" --ignore-not-found \
       --cascade=foreground --wait=true --timeout=45s; then
    printf 'Failed to clean up fixtures for %s.\n' "$run_id" >&2
    status=1
  fi
  exit "$status"
}

submit_job() {
  local name=$1 gpus=$2 duration=$3
  jq --arg name "$name" --arg run_label "$run_label" --arg run "$run_id" \
    --arg resource "$GPU_RESOURCE" --argjson gpus "$gpus" --arg duration "$duration" '
    .metadata.name = $name
    | .metadata.labels[$run_label] = $run
    | .spec.template.metadata.labels[$run_label] = $run
    | (.spec.template.spec.containers[] | select(.name == "worker")) |= (
        .resources.requests[$resource] = $gpus
        | .resources.limits[$resource] = $gpus
        | (.env[] | select(.name == "SIM_DURATION_SECONDS") | .value) = $duration
      )
  ' <<< "$job_template" | task_kube create -f - -o jsonpath='{.metadata.uid}'
}

wait_for_pods() {
  local timeout=$1 check=$2 snapshot result
  local deadline=$((SECONDS + timeout))
  while (( SECONDS < deadline )); do
    if snapshot=$(task_kube get pods --selector "$selector" -o json) &&
      result=$(jq -er --arg check "$check" --arg job_a "$job_a_uid" --arg job_b "$job_b_uid" \
        --arg job_waiting "$job_waiting_uid" --arg pod_uid "$waiting_pod_uid" \
        --arg node_a "$NODE_A" --arg node_b "$NODE_B" \
        -f "$ROOT_DIR/scripts/kind/jq/check-smoke-pods.jq" <<< "$snapshot"); then
      printf '%s\n' "$result"
      return 0
    fi
    sleep 1
  done
  printf 'Timed out after %ss while %s.\n' "$timeout" "$stage" >&2
  return 1
}

require_commands docker kind kubectl jq
resolve_gpu_nodes
nodes=$(kube get nodes "$NODE_A" "$NODE_B" -o json)
verify_cluster "$nodes"
job_template=$(task_kube create --dry-run=client -f "$ROOT_DIR/config/kind/gpu-job.yaml" -o json)
load_worker_image "$nodes" "$job_template"
require_idle_gpus

run_id="gpu-smoke-$(date +%s)-$$-$RANDOM"
run_label=demo.example.com/smoke-run
selector="$run_label=$run_id"
job_a="$run_id-4"
job_b="$run_id-2"
job_waiting="$run_id-1"
job_a_uid='' job_b_uid='' job_waiting_uid='' waiting_pod_uid=''

stage='starting the 4-GPU worker on node-a'
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM
job_a_uid=$(submit_job "$job_a" 4 90)
wait_for_pods 60 a-running >/dev/null
printf '4-GPU worker is running on node-a (%s).\n' "$NODE_A"

stage='starting the 2-GPU worker on node-b'
job_b_uid=$(submit_job "$job_b" 2 240)
wait_for_pods 45 both-running >/dev/null
printf '2-GPU worker is running on node-b (%s).\n' "$NODE_B"

stage='observing the 1-GPU Pod waiting while both nodes are occupied'
job_waiting_uid=$(submit_job "$job_waiting" 1 60)
waiting_pod_uid=$(wait_for_pods 30 waiting)
printf '1-GPU Pod %s is unbound with PodScheduled=False (Unschedulable).\n' "$waiting_pod_uid"

stage='waiting for the 4-GPU Job to finish naturally'
task_kube wait --for=condition=Complete "job/$job_a" --timeout=120s

stage='verifying that the same 1-GPU Pod starts on node-a while node-b is still occupied'
wait_for_pods 45 rescheduled >/dev/null
printf 'The same 1-GPU Pod %s is running on node-a (%s) while the 2-GPU worker is still running on node-b.\n' \
  "$waiting_pod_uid" "$NODE_A"
