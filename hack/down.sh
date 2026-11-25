#!/usr/bin/env bash
# Remove the disposable local stack. Explicit invocation only.
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
KIND_CLUSTER_NAME="${KIND_CLUSTER_NAME:-kind}"

if [[ -x "${ROOT}/.ate/substrate/hack/delete-kind-cluster.sh" ]]; then
  (cd "${ROOT}/.ate/substrate" && ./hack/delete-kind-cluster.sh)
else
  kind delete cluster --name "${KIND_CLUSTER_NAME}"
fi
