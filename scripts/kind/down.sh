#!/usr/bin/env bash
set -euo pipefail

source "$(dirname -- "${BASH_SOURCE[0]}")/common.sh"
require_commands kind

if ! kind delete cluster --name "$CLUSTER_NAME"; then
  printf 'Cluster deletion failed. Retrying once in 10 seconds.\n' >&2
  sleep 10
  kind delete cluster --name "$CLUSTER_NAME"
fi
