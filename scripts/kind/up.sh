#!/usr/bin/env bash
set -euo pipefail

source "$(dirname -- "${BASH_SOURCE[0]}")/common.sh"

advertise_gpu() {
  local node=$1 capacity=$2 patch
  patch=$(jq -cn --arg capacity "$capacity" \
    '[{op: "add", path: "/status/capacity/demo.example.com~1gpu", value: $capacity}]')
  kube patch node "$node" --subresource=status --type=json --patch "$patch"
}

wait_for_gpu_capacity() {
  local deadline=$((SECONDS + 90)) last_snapshot='' snapshot
  while (( SECONDS < deadline )); do
    if snapshot=$(kube get nodes "$NODE_A" "$NODE_B" -o json); then
      last_snapshot=$snapshot
      if nodes_have_expected_gpu <<< "$snapshot"; then
        show_gpu_nodes <<< "$snapshot"
        return 0
      fi
    fi
    sleep 2
  done

  printf 'Timed out waiting for %s capacity and allocatable values: node-a (%s)=%s, node-b (%s)=%s.\n' \
    "$GPU_RESOURCE" "$NODE_A" "$GPU_A" "$NODE_B" "$GPU_B" >&2
  if [[ -n $last_snapshot ]]; then
    show_gpu_nodes <<< "$last_snapshot" >&2
  else
    printf 'No worker status could be read.\n' >&2
  fi
  return 1
}

require_commands docker kind kubectl jq

clusters=$(kind get clusters)
if [[ $'\n'"$clusters"$'\n' == *$'\n'"$CLUSTER_NAME"$'\n'* ]]; then
  printf 'Reusing kind cluster %s\n' "$CLUSTER_NAME"
  kind export kubeconfig --name "$CLUSTER_NAME"
else
  kind create cluster --name "$CLUSTER_NAME" --config "$ROOT_DIR/config/kind/cluster.yaml" --wait 120s
fi

resolve_gpu_nodes
kube wait --for=condition=Ready "node/$NODE_A" "node/$NODE_B" --timeout=90s
kube apply -f "$ROOT_DIR/config/kind/namespace.yaml"
kube wait --for=jsonpath='{.status.phase}'=Active "namespace/$TASK_NAMESPACE" --timeout=30s

advertise_gpu "$NODE_A" "$GPU_A"
advertise_gpu "$NODE_B" "$GPU_B"
wait_for_gpu_capacity
kube apply -k "$ROOT_DIR/config/kind/gpu-scheduler"
kube --namespace kube-system --request-timeout=95s rollout status deployment/mini-ai-gpu-scheduler --timeout=90s
printf 'Cluster %s is ready. Namespace %s is Active. GPU scheduler gpu-binpack is ready.\n' "$CLUSTER_NAME" "$TASK_NAMESPACE"
