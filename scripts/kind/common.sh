#!/usr/bin/env bash

readonly CLUSTER_NAME=mini-ai
readonly KUBE_CONTEXT=kind-mini-ai
readonly TASK_NAMESPACE=mini-ai-tasks
readonly GPU_RESOURCE=demo.example.com/gpu
readonly NODE_LABEL=demo.example.com/gpu-node
readonly GPU_A=4 GPU_B=2
ROOT_DIR=$(CDPATH= cd -- "$(dirname -- "${BASH_SOURCE[0]}")/../.." && pwd)

require_commands() {
  local command
  for command in "$@"; do
    if ! command -v "$command" >/dev/null; then
      printf 'Required command not found: %s\n' "$command" >&2
      return 1
    fi
  done
}

kube() {
  kubectl --context "$KUBE_CONTEXT" --request-timeout=10s "$@"
}

task_kube() {
  kube --namespace "$TASK_NAMESPACE" "$@"
}

resolve_gpu_nodes() {
  local nodes names
  nodes=$(kube get nodes -o json) || return 1
  if ! names=$(jq -er --arg node_label "$NODE_LABEL" \
    -f "$ROOT_DIR/scripts/kind/jq/resolve-gpu-nodes.jq" <<< "$nodes"); then
    printf 'Expected one control plane and one worker for each %s value (a, b). Found:\n' "$NODE_LABEL" >&2
    jq -r --arg node_label "$NODE_LABEL" '
      .items[] | [.metadata.name,
        (if .metadata.labels | has("node-role.kubernetes.io/control-plane") then "control-plane" else "worker" end),
        (.metadata.labels[$node_label] // "-")] | @tsv
    ' <<< "$nodes" >&2
    return 1
  fi
  read -r NODE_A NODE_B <<< "$names"
}

nodes_have_expected_gpu() {
  jq -e --arg resource "$GPU_RESOURCE" --arg a "$NODE_A" --arg b "$NODE_B" \
    --arg gpu_a "$GPU_A" --arg gpu_b "$GPU_B" '
    def matches($name; $gpus): any(.items[];
      .metadata.name == $name
      and .status.capacity[$resource] == $gpus
      and .status.allocatable[$resource] == $gpus
      and any(.status.conditions[]?; .type == "Ready" and .status == "True"));
    matches($a; $gpu_a) and matches($b; $gpu_b)
  ' >/dev/null
}

show_gpu_nodes() {
  jq -r --arg resource "$GPU_RESOURCE" --arg a "$NODE_A" '
    .items[] | [
      (if .metadata.name == $a then "node-a" else "node-b" end),
      .metadata.name,
      "Ready=" + ([.status.conditions[]? | select(.type == "Ready") | .status][0] // "missing"),
      "capacity=" + (.status.capacity[$resource] // "missing"),
      "allocatable=" + (.status.allocatable[$resource] // "missing")
    ] | @tsv
  '
}
