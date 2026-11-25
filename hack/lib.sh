#!/usr/bin/env bash
# Shared shell helpers for the minion local stack. Sourced, never executed.
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"

require() {
  local missing=()
  for tool in "$@"; do
    command -v "$tool" >/dev/null 2>&1 || missing+=("$tool")
  done
  if ((${#missing[@]})); then
    echo "missing required tools: ${missing[*]}" >&2
    exit 1
  fi
}

# resolve_ate_source prints a substrate checkout at exactly v1.0.1. It never
# rewrites an existing checkout: a dirty, wrong-origin or wrong-tag checkout is
# a hard failure, not something to repair in place.
resolve_ate_source() {
  local candidates=()
  [[ -n "${MINION_ATE_SOURCE:-}" ]] && candidates+=("${MINION_ATE_SOURCE}")
  candidates+=("${ROOT}/../substrate" "${ROOT}/.ate/substrate")
  local dir
  for dir in "${candidates[@]}"; do
    [[ -d "${dir}/.git" ]] || continue
    local origin
    origin="$(git -C "${dir}" remote get-url origin 2>/dev/null || true)"
    case "${origin}" in
      *agent-substrate/substrate*) ;;
      *) echo "ignoring ${dir}: origin is ${origin:-none}" >&2; continue ;;
    esac
    if [[ -n "$(git -C "${dir}" status --porcelain)" ]]; then
      echo "${dir} is dirty; commit or clean it before provisioning" >&2
      exit 1
    fi
    if [[ "$(git -C "${dir}" describe --tags --exact-match 2>/dev/null || true)" != "v1.0.1" ]]; then
      echo "${dir} is not checked out at v1.0.1; refusing to revise an existing checkout" >&2
      exit 1
    fi
    echo "${dir}"
    return 0
  done
  local clone="${ROOT}/.ate/substrate"
  echo "cloning substrate v1.0.1 into ${clone}" >&2
  mkdir -p "${ROOT}/.ate"
  git clone --quiet --branch v1.0.1 --depth 1 https://github.com/agent-substrate/substrate.git "${clone}" >&2 ||
    { echo "clone of v1.0.1 failed; the tag may not exist" >&2; exit 1; }
  echo "${clone}"
}

# ensure_editor_policy grants the controller's ServiceAccount the editor role on
# an atespace. Existing bindings and metadata.uid/version are preserved: update
# replaces the whole policy and requires them.
ensure_editor_policy() {
  local atespace="$1" namespace="$2" serviceaccount="$3"
  local member="user:system:serviceaccount:${namespace}:${serviceaccount}"
  local tmp
  tmp="$(mktemp)"

  merge_policy() {
    ATESPACE="${atespace}" MEMBER="${member}" python3 - "${tmp}" >"${tmp}.next" <<'PY'
import json, os, sys
doc = json.load(open(sys.argv[1]))
bindings = doc.setdefault("bindings", [])
member = os.environ["MEMBER"]
for b in bindings:
    if b.get("role") == "editor":
        if member not in b.setdefault("members", []):
            b["members"].append(member)
        break
else:
    bindings.append({"role": "editor", "members": [member]})
print(json.dumps(doc))
PY
  }

  # `get` on an atespace without a policy exits 0 with no document, so the
  # result is parsed rather than trusted.
  if kubectl ate get access-policy -a "${atespace}" -o json >"${tmp}" 2>/dev/null &&
     python3 -c 'import json,sys; json.load(open(sys.argv[1]))' "${tmp}" 2>/dev/null; then
    merge_policy
    kubectl ate update access-policy -a "${atespace}" -f "${tmp}.next" >/dev/null
    rm -f "${tmp}" "${tmp}.next"
    echo "    editor granted: ${member}"
    return 0
  fi

  cat >"${tmp}" <<EOF
metadata:
  name: default
bindings:
- role: editor
  members:
  - ${member}
EOF
  if kubectl ate create access-policy -a "${atespace}" -f "${tmp}" >/dev/null 2>&1; then
    rm -f "${tmp}"
    echo "    access policy created: ${member}"
    return 0
  fi
  # Another writer created it between the get and the create.
  if kubectl ate get access-policy -a "${atespace}" -o json >"${tmp}" 2>/dev/null &&
     python3 -c 'import json,sys; json.load(open(sys.argv[1]))' "${tmp}" 2>/dev/null; then
    merge_policy
    kubectl ate update access-policy -a "${atespace}" -f "${tmp}.next" >/dev/null
    rm -f "${tmp}" "${tmp}.next"
    echo "    editor granted after a concurrent create: ${member}"
    return 0
  fi
  rm -f "${tmp}" "${tmp}.next"
  echo "    could not read or create the access policy for ${atespace}" >&2
  return 1
}

# grant_secret_namespace lets an atespace resolve Secrets in a namespace,
# merging into the provider policy rather than replacing other entries.
grant_secret_namespace() {
  local atespace="$1" namespace="$2"
  local tmp
  tmp="$(mktemp)"
  kubectl -n ate-system get configmap k8s-credential-provider-namespace-policy -o json >"${tmp}"
  ATESPACE="${atespace}" NAMESPACE="${namespace}" python3 - "${tmp}" >"${tmp}.next" <<'PY'
import json, os, sys
doc = json.load(open(sys.argv[1]))
policy = doc.setdefault("data", {}).get("namespace-policy.yaml", "")
atespace = os.environ["ATESPACE"]
namespace = os.environ["NAMESPACE"]
block = (
    "policies:\n"
    f"- atespace: {atespace}\n"
    "  allowedNamespaces:\n"
    f"  - {namespace}\n"
)
if f"atespace: {atespace}" in policy:
    out = policy
elif "policies: []" in policy:
    out = policy.replace("policies: []", block.rstrip("\n"))
elif "policies:" in policy:
    out = policy.replace("policies:", "policies:\n- atespace: " + atespace +
                         "\n  allowedNamespaces:\n  - " + namespace, 1)
else:
    out = policy + ("\n" if policy and not policy.endswith("\n") else "") + block
doc["data"]["namespace-policy.yaml"] = out
print(json.dumps(doc))
PY
  kubectl apply -f "${tmp}.next" >/dev/null
  rm -f "${tmp}" "${tmp}.next"
  echo "    ${atespace} may resolve Secrets in ${namespace}"
}

# install_corp_ca makes the kind node trust the workstation's TLS interception
# root. Docker Desktop trusts it; the node's containerd does not, so every
# image pull fails with "certificate signed by unknown authority" behind a
# corporate proxy. The CA is copied into the node and the system bundle is
# rebuilt; containerd reads system roots per request, so it needs no restart.
install_corp_ca() {
  local nodes ca
  nodes="$(kubectl get nodes -o jsonpath='{.items[*].metadata.name}')"
  if [[ -z "${nodes}" ]]; then
    echo "    no kind node yet; skipping CA install" >&2
    return 0
  fi
  ca="$(mktemp)"
  export_corp_ca_bundle "${ca}"
  if [[ ! -s "${ca}" ]]; then
    echo "    no corporate root in the system keychain; skipping CA install" >&2
    rm -f "${ca}"
    return 0
  fi
  local node
  for node in ${nodes}; do
    docker cp "${ca}" "${node}:/usr/local/share/ca-certificates/minion-corp-ca.crt" >/dev/null
    # containerd's Go TLS stack caches system roots per process: append the
    # certificate to the bundle it reads and restart it, rather than relying on
    # update-ca-certificates (which skips files it does not own).
    if docker exec "${node}" sh -c '
      set -e
      cert=/usr/local/share/ca-certificates/minion-corp-ca.crt
      chown 0:0 "${cert}"
      chmod 644 "${cert}"
      sig=$(sed -n "2p" "${cert}" | cut -c1-24)
      if grep -q "${sig}" /etc/ssl/certs/ca-certificates.crt; then
        exit 7
      fi
      cat "${cert}" >> /etc/ssl/certs/ca-certificates.crt
      systemctl restart containerd
      for _ in $(seq 1 30); do
        systemctl is-active --quiet containerd && exit 0
        sleep 1
      done
      exit 1
    ' >/dev/null 2>&1; then
      echo "     trusts the workstation CA"
    else
      status=$?
      if [[ "${status}" == "7" ]]; then
        echo "    ${node} already trusts the workstation CA"
      else
        echo "    failed to install the CA on ${node}" >&2
        rm -f "${ca}"
        return 1
      fi
    fi
  done
  rm -f "${ca}"
  return 0
}

# build_image builds and pushes one image, writing buildx metadata to a file.
build_image() {
  local dockerfile="$1" tag="$2" platform="$3" metadata="$4"
  local ca_args=()
  if [[ -n "${CORP_CA_B64:-}" ]]; then
    ca_args=(--build-arg "CORP_CA_B64=${CORP_CA_B64}")
  fi
  docker buildx build --push --platform "${platform}" \
    --metadata-file "${metadata}" "${ca_args[@]}" \
    -t "${tag}" -f "${dockerfile}" "${ROOT}" >/dev/null
}

# export_corp_ca_bundle writes the workstation's trust anchors for the internal
# PKI and the TLS interception proxy. Docker Desktop trusts them; kind nodes,
# build containers and the substrate egress gateway do not.
export_corp_ca_bundle() {
  local out="$1"
  : >"${out}"
  if ! command -v security >/dev/null 2>&1; then
    return 0
  fi
  security find-certificate -a -c "ss-p-asia-southeast1" -p /Library/Keychains/System.keychain >>"${out}" 2>/dev/null || true
  security find-certificate -a -c "Zscaler" -p /Library/Keychains/System.keychain >>"${out}" 2>/dev/null || true
}

# corp_ca_b64 exports that bundle for image builds: Go and Bun verify every
# module and package fetch inside a build container.
corp_ca_b64() {
  local tmp
  tmp="$(mktemp)"
  export_corp_ca_bundle "${tmp}"
  if [[ -s "${tmp}" ]]; then
    base64 <"${tmp}" | tr -d '\n'
  fi
  rm -f "${tmp}"
}

# image_ref prints a digest-pinned reference from buildx metadata.
image_ref() {
  local repo="$1" metadata="$2"
  python3 - "${repo}" "${metadata}" <<'PY'
import json, sys
repo, path = sys.argv[1], sys.argv[2]
meta = json.load(open(path))
digest = meta.get("containerimage.digest")
if not digest:
    raise SystemExit("no containerimage.digest in " + path)
print(f"{repo}@{digest}")
PY
}

# trust_egress_upstream_ca gives the substrate egress gateway the corporate
# trust anchors. Envoy verifies an https upstream against
# /etc/ssl/certs/ca-certificates.crt inside its container, which carries only
# public roots; behind a corporate PKI the upstream handshake then fails with
# "unable to get local issuer certificate" and every https rule returns 503.
# The deployment gets a Secret mounted over that bundle: the image's own roots
# plus the corporate chain.
trust_egress_upstream_ca() {
  local ns=ate-system
  if kubectl -n "${ns}" get deploy atenet-egress -o jsonpath='{.spec.template.spec.volumes[?(@.name=="minion-upstream-ca")].name}' 2>/dev/null | grep -q minion-upstream-ca; then
    echo "    egress gateway already trusts the corporate chain"
    return 0
  fi
  local image bundle corp
  image="$(kubectl -n "${ns}" get deploy atenet-egress -o jsonpath='{.spec.template.spec.containers[?(@.name=="envoy")].image}')"
  if [[ -z "${image}" ]]; then
    echo "    egress gateway not found; skipping upstream CA" >&2
    return 0
  fi
  bundle="$(mktemp)"
  corp="$(mktemp)"
  docker pull -q "${image}" >/dev/null
  docker run --rm --entrypoint cat "${image}" /etc/ssl/certs/ca-certificates.crt >"${bundle}"
  export_corp_ca_bundle "${corp}"
  if [[ ! -s "${corp}" ]]; then
    echo "    no corporate root in the system keychain; skipping upstream CA" >&2
    rm -f "${bundle}" "${corp}"
    return 0
  fi
  cat "${corp}" >>"${bundle}"
  kubectl -n "${ns}" create secret generic minion-egress-upstream-ca \
    --from-file=ca-certificates.crt="${bundle}" --dry-run=client -o yaml | kubectl apply -f - >/dev/null
  kubectl -n "${ns}" patch deploy atenet-egress --type=strategic -p '{"spec":{"template":{"spec":{"volumes":[{"name":"minion-upstream-ca","secret":{"secretName":"minion-egress-upstream-ca"}}],"containers":[{"name":"envoy","volumeMounts":[{"name":"minion-upstream-ca","mountPath":"/etc/ssl/certs/ca-certificates.crt","subPath":"ca-certificates.crt","readOnly":true}]}]}}}}' >/dev/null
  kubectl -n "${ns}" rollout status deploy/atenet-egress --timeout=180s >/dev/null
  rm -f "${bundle}" "${corp}"
  echo "    egress gateway trusts the corporate chain"
}
