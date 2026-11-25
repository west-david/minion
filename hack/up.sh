#!/usr/bin/env bash
# Provision a disposable local Agent Substrate stack plus the minion controller.
# The cluster is left running; teardown is an explicit `hack/down.sh`.
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
source "${ROOT}/hack/lib.sh"

require docker kubectl go
export ATE_INSTALL_KIND=true
ATE_DIR="$(resolve_ate_source)"
export PATH="${ROOT}/.ate/bin:${PATH}"
ATE_REGISTRY="localhost:${KIND_REGISTRY_PORT:-5001}"

echo "==> substrate checkout: ${ATE_DIR} ($(git -C "${ATE_DIR}" describe --tags --exact-match))"

if docker inspect kind-control-plane >/dev/null 2>&1; then
  echo "==> kind cluster already present"
else
  echo "==> kind cluster and local registry"
  # The ATE scripts resolve their repository root with `git rev-parse
  # --show-toplevel`, which follows the working directory: run them from
  # inside the checkout.
  (cd "${ATE_DIR}" && ./hack/create-kind-cluster.sh)
fi
echo "==> node trust for image pulls"
install_corp_ca

echo "==> build kubectl-ate"
mkdir -p "${ROOT}/.ate/bin"
(cd "${ATE_DIR}" && go build -o "${ROOT}/.ate/bin/kubectl-ate" ./cmd/kubectl-ate)

if kubectl -n ate-system get deploy/ate-api-server >/dev/null 2>&1; then
  echo "==> ate-system already deployed"
else
  echo "==> deploy ate-system"
  # The release images are pinned to the same tag as the checkout. Building
  # envoy-dataplane from source fails behind a TLS-intercepting proxy (cargo's
  # git fetch cannot verify the intercepted certificate), so the default is the
  # published image set; MINION_ATE_BUILD=1 forces a source build.
  image_args=()
  if [[ "${MINION_ATE_BUILD:-0}" != "1" ]]; then
    image_args=(--image-repo=ghcr.io/agent-substrate/substrate --image-tag=v1.0.1)
  fi
  (cd "${ATE_DIR}" && go run ./cmd/ate-setup deploy ate-system "${image_args[@]}" \
    --credential-provider='{"name":"k8s.io"}' \
    --ingress-allowed-spiffe-ids="spiffe://cluster.local/ns/ate-system/sa/atenet-client,spiffe://cluster.local/ns/minion-system/sa/minion-controller")
fi

echo "==> egress upstream trust"
trust_egress_upstream_ca

echo "==> minion namespace and storage"
kubectl apply -f "${ROOT}/deploy/namespace.yaml"

echo "==> atespace minion"
if ! kubectl ate get atespace minion >/dev/null 2>&1; then
  kubectl ate create atespace minion
fi
ensure_editor_policy minion minion-system minion-controller

echo "==> credential provider namespace policy"
grant_secret_namespace minion minion-system
kubectl -n ate-system rollout restart deploy/k8s-credential-provider
kubectl -n ate-system rollout status deploy/k8s-credential-provider --timeout=180s

echo "==> secrets"
if [[ -n "${LITELLM_API_KEY:-}" ]]; then
  kubectl -n minion-system create secret generic minion-litellm \
    --from-literal=token="${LITELLM_API_KEY}" --dry-run=client -o yaml | kubectl apply -f - >/dev/null
  echo "    minion-litellm written"
else
  echo "    LITELLM_API_KEY absent: model egress is unconfigured"
fi
if [[ -n "${GH_TOKEN:-}" ]]; then
  kubectl -n minion-system create secret generic minion-github \
    --from-literal=token="${GH_TOKEN}" --dry-run=client -o yaml | kubectl apply -f - >/dev/null
  echo "    minion-github written"
else
  echo "    GH_TOKEN absent: real-forge integration is unconfigured"
fi

if [[ ! -f "${ROOT}/.ate/signing/minion_signing" ]]; then
  mkdir -p "${ROOT}/.ate/signing"
  ssh-keygen -t ed25519 -N "" -C "minion-controller" -f "${ROOT}/.ate/signing/minion_signing" >/dev/null
  echo "    signing key generated; register its public half as a signing key:"
  echo "    ${ROOT}/.ate/signing/minion_signing.pub"
fi
kubectl -n minion-system create secret generic minion-signing \
  --from-file=key="${ROOT}/.ate/signing/minion_signing" --dry-run=client -o yaml | kubectl apply -f - >/dev/null
echo "    minion-signing written"

echo "==> worker pool"
# A worker multiplexes actors: the scheduler places another one while the
# worker's free CPU and memory still cover the actor's limits, so concurrency
# per worker is floor(limits / actor limits). The worker reports its own cgroup
# limit less a 64 MiB reserve as capacity, while the node schedules on
# requests, so requests sit below limits.
#
# Small node (a kind node gets the Docker VM): one 6500m / 6300Mi worker hosts
# two 2000m / 3Gi actors. A coder building a Go repository is killed at a 2 GiB
# sandbox limit, so the actor limit has to cover a compile; three actors do not
# fit three gigabytes each on an 8 GiB machine. Bigger machines get two
# 4 CPU / 8 GiB workers. Every value is an explicit override.
NODE_MEMORY_KI="$(kubectl get node kind-control-plane -o jsonpath='{.status.allocatable.memory}' 2>/dev/null | tr -d 'Ki')"
if [[ -n "${NODE_MEMORY_KI}" && "${NODE_MEMORY_KI}" -lt 12582912 ]]; then
  DEF_REPLICAS=1
  DEF_WORKER_CPU=6500m; DEF_WORKER_MEMORY=6300Mi
  DEF_WORKER_CPU_REQUEST=4000m; DEF_WORKER_MEMORY_REQUEST=4000Mi
  DEF_ACTOR_MEMORY=3Gi
else
  DEF_REPLICAS=2
  DEF_WORKER_CPU=4; DEF_WORKER_MEMORY=8Gi
  DEF_WORKER_CPU_REQUEST=4; DEF_WORKER_MEMORY_REQUEST=8Gi
  DEF_ACTOR_MEMORY=4Gi
fi
WORKER_REPLICAS="${MINION_WORKER_REPLICAS:-${DEF_REPLICAS}}"
WORKER_CPU="${MINION_WORKER_CPU:-${DEF_WORKER_CPU}}"
WORKER_MEMORY="${MINION_WORKER_MEMORY:-${DEF_WORKER_MEMORY}}"
WORKER_CPU_REQUEST="${MINION_WORKER_CPU_REQUEST:-${DEF_WORKER_CPU_REQUEST}}"
WORKER_MEMORY_REQUEST="${MINION_WORKER_MEMORY_REQUEST:-${DEF_WORKER_MEMORY_REQUEST}}"
TMP_POOL="$(mktemp)"
sed -e "s|__WORKER_REPLICAS__|${WORKER_REPLICAS}|g" \
    -e "s|__WORKER_CPU_REQUEST__|${WORKER_CPU_REQUEST}|g" \
    -e "s|__WORKER_MEMORY_REQUEST__|${WORKER_MEMORY_REQUEST}|g" \
    -e "s|__WORKER_CPU__|${WORKER_CPU}|g" \
    -e "s|__WORKER_MEMORY__|${WORKER_MEMORY}|g" \
    "${ROOT}/deploy/workerpool.yaml" >"${TMP_POOL}"
(cd "${ATE_DIR}" && KO_DOCKER_REPO="${ATE_REGISTRY}" ./hack/run-tool.sh ko resolve -f "${TMP_POOL}") | kubectl apply -f -
rm -f "${TMP_POOL}"

echo "==> images"
export CORP_CA_B64="$(corp_ca_b64)"
PLATFORM="linux/$(go env GOARCH)"
TMP="$(mktemp -d)"
trap 'rm -rf "${TMP}"' EXIT
build_image "${ROOT}/Dockerfile.controller" "${ATE_REGISTRY}/minion/controller:dev" "${PLATFORM}" "${TMP}/controller.json"
build_image "${ROOT}/images/actor/Dockerfile" "${ATE_REGISTRY}/minion/actor:dev" "${PLATFORM}" "${TMP}/actor.json"
CONTROLLER_IMAGE="$(image_ref "${ATE_REGISTRY}/minion/controller" "${TMP}/controller.json")"
ACTOR_IMAGE="$(image_ref "${ATE_REGISTRY}/minion/actor" "${TMP}/actor.json")"

echo "==> controller"
# The publishing identity is the operator's, not the deploy script's: it is
# required for forge=github and normally lives in the state config
# ($MINION_STATE/config.json, written through the API). An empty value here
# leaves the config in charge instead of substituting a placeholder that
# GitHub can never verify.
GIT_AUTHOR_NAME="${MINION_GIT_AUTHOR_NAME:-}"
GIT_AUTHOR_EMAIL="${MINION_GIT_AUTHOR_EMAIL:-}"
FORGE="${MINION_FORGE:-fixture}"
ACTOR_CPU="${MINION_ACTOR_CPU_MILLICORES:-2000}"
ACTOR_MEMORY="${MINION_ACTOR_MEMORY_BYTES:-${DEF_ACTOR_MEMORY}}"
if [[ "${FORGE}" == "github" ]]; then
  REGISTRY_REPO="${MINION_REGISTRY_REPO:-}"
else
  REGISTRY_REPO="${MINION_REGISTRY_REPO:-fixture/registry}"
fi

# The controller container verifies GitHub's certificate against the corporate
# chain, so its system bundle is the image's public roots plus the workstation
# anchors. The deployment mounts this Secret over /etc/ssl/certs/ca-certificates.crt.
PUBLIC_ROOTS="$(mktemp)"
TRUST_BUNDLE="$(mktemp)"
docker run --rm --entrypoint cat "${CONTROLLER_IMAGE}" /etc/ssl/certs/ca-certificates.crt >"${PUBLIC_ROOTS}"
export_corp_ca_bundle "${TRUST_BUNDLE}"
cat "${PUBLIC_ROOTS}" >>"${TRUST_BUNDLE}"
kubectl -n minion-system create secret generic minion-corp-ca \
  --from-file=ca-certificates.crt="${TRUST_BUNDLE}" --dry-run=client -o yaml |
  kubectl apply --server-side -f - >/dev/null
rm -f "${PUBLIC_ROOTS}" "${TRUST_BUNDLE}"

sed -e "s|__CONTROLLER_IMAGE__|${CONTROLLER_IMAGE}|g" \
    -e "s|__ACTOR_IMAGE__|${ACTOR_IMAGE}|g" \
    -e "s|__FORGE__|${FORGE}|g" \
    -e "s|__REGISTRY_REPO__|${REGISTRY_REPO}|g" \
    -e "s|__ACTOR_CPU__|${ACTOR_CPU}|g" \
    -e "s|__ACTOR_MEMORY__|${ACTOR_MEMORY}|g" \
    -e "s|__GIT_AUTHOR_NAME__|${GIT_AUTHOR_NAME}|g" \
    -e "s|__GIT_AUTHOR_EMAIL__|${GIT_AUTHOR_EMAIL}|g" \
    "${ROOT}/deploy/controller.yaml" | kubectl apply -f -
kubectl -n minion-system rollout status deploy/minion-controller --timeout=300s

cat <<EOF

minion is up on the local kind cluster.

  controller image  ${CONTROLLER_IMAGE}
  actor image       ${ACTOR_IMAGE}
  forge             ${FORGE} (${REGISTRY_REPO})

  minion ui
  minion submit --objective "..." --repo <owner/name> --accept "go test ./... passes"
EOF
