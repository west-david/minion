# minion — working notes for agents

Minion turns a repository objective into independently reviewed draft pull
requests and, optionally, one human-approved registry change. A controller in
Kubernetes owns all state; each agent is an Agent Substrate (ATE) actor running
an OMP session in its own gVisor sandbox.

Read `README.md` for the shape and the invariants. This file adds the
conventions an agent editing the repo must follow.

## Layout

| Path | What lives there |
|---|---|
| `cmd/minion` | CLI entrypoint: `up`, `serve`, `actor`, `ui`, `submit`, `list`, `show`, `watch`, `steer`, `resolve`, `cancel`, `suspend`, `resume`, `workspace`, `registry`, `promote` |
| `internal/domain` | The shared contract. No imports from other minion packages. |
| `internal/store` | SQLite in WAL mode, one transaction per state change, `BEGIN IMMEDIATE` spawn admission |
| `internal/ate` | The only ATE client: control-plane gRPC, actor template/egress policy, router calls, actor token verification |
| `internal/controller` | Policy, service, reconciler loop, HTTP API (public + internal) |
| `internal/actor` | Supervisor inside the sandbox: OMP RPC, host tools, durable inbox/outbox, workspace and role bundles |
| `internal/forge` | Controller-mediated Git and pull requests (fixture and GitHub backends) |
| `internal/registry` | Role/skill registry loading, proposal validation, promotion |
| `registry/` | Built-in role templates and prompts, embedded into the controller |
| `web/` | React + Vite UI, embedded into the controller binary |
| `deploy/` | Kubernetes manifests and the provisioning inputs |
| `hack/` | Local stack orchestration (`up.sh`, `down.sh`, `lib.sh`) |

## Commands

```sh
go build ./...
go test -race ./internal/store ./internal/controller ./internal/actor ./internal/forge ./internal/registry ./internal/ate
go test ./...
cd web && bun install && bun run test && bun run build && bun run typecheck

./hack/up.sh        # kind + ATE v1.0.1 + controller, leaves the cluster running
./hack/down.sh      # deletes the kind cluster (explicit only)
./bin/minion ui     # loopback port-forward to the UI
```

Run the focused race suite before reporting a change. Add a test for behaviour
that can regress silently: budget/lineage admission, review binding, check
gates, bundle base/head validation, resume/recovery, proposal shape.

## Hard rules

- The controller is the only writer of intent, agent and read-model state. Every
  state change commits in the same transaction as the event that explains it.
- An actor never holds forge credentials and has no forge egress rule. It commits
  locally; the controller ingests `base..HEAD`, verifies ancestry and pushes.
- A review is bound to one head SHA. `ready` requires, for every coder head, a
  stored result, an approving review at that same SHA and a non-empty green check
  set at that SHA. `neutral` and `skipped` are not success.
- Published changes are drafts. Nothing marks ready, approves or merges.
- One agent is one ATE actor with one OMP session id; `task`/`eval` stay
  unreachable so an in-process subagent cannot impersonate an actor.
- Suspend only when the actor reports settled, inbox empty, no host tool running,
  outbox acknowledged. Always `DURABILITY_MODE_SYNCHRONOUS`.

## Credentials and identity

Every credential has exactly one holder, and its carrier is a platform feature,
not an environment variable baked into an image.

| Flow | Holder | Mechanism |
|---|---|---|
| Controller → ATE api | controller pod | Projected ServiceAccount token, audience `api.ate-system.svc`, re-read per RPC; authorized by the atespace access policy binding `user:system:serviceaccount:minion-system:minion-controller` → `editor` |
| ATE → identify the controller | router | mTLS client certificate from the `podidentity.podcert.ate.dev/identity` signer; the SPIFFE ID is in the router's ingress allowlist |
| Actor → controller | actor | ATE-minted actor JWT injected by egress on `minion-controller.minion-system.svc.cluster.local`.audience `https://minion.local/control`, lifetime 900s. Verified by OIDC discovery at `https://idp.ate-system.svc`, `sub` must be `actor/minion/<agent>`, claims must match the stored agent uid |
| Actor → model gateway | egress gateway | `ate-secret://k8s.io/default/minion-system/minion-litellm/token`, resolved by the bundled `k8s.io` credential provider; the atespace is granted the `minion-system` namespace in `k8s-credential-provider-namespace-policy` |
| Controller → forge | controller pod | A Kubernetes Secret mounted as a file (`minion-github/token`); `GIT_ASKPASS` reads it, so the token never appears in argv, URL, config or logs |

Rules that follow:

- Secret **material** never enters a values file, a manifest, an image, an env
  literal, the request body or a log. Values and manifests carry secret
  **references** (`secretName`, key, `ate-secret://…` URI).
- The controller does not use ATE credential injection for GitHub: that provider
  serves actor egress. A controller's own credential is a mounted Secret, owned
  by whoever operates the cluster.
- Anything an actor may reach is an egress policy rule. The actor policy is
  exactly two rules: the controller (with an actor JWT) and the model gateway
  (with the provider credential). Adding a rule is a security change, not a
  configuration tweak.
- New actor-facing hostnames are added as `EgressPolicy` entries with the
  narrowest hostname and port that work; no wildcard.

## Deployment standard

Target: `deploy/chart` — a Helm chart whose `values.yaml` carries the
environment-specific facts (namespace, digest-pinned images, actor and worker
sizing, worker replicas, forge mode, registry repo, secret names, egress
hostnames, resource limits). One `helm upgrade --install` produces the whole
workload.

- Images are referenced by digest; a template holds no tag.
- Secret names come from values; secret values never do.
- The chart owns the namespace, ServiceAccount, PVC, WorkerPool, controller
  Deployment/Service and the atespace access-policy grant. Nothing patches a live
  object after apply.
- Optional environment trust injection is a chart value (an extra CA bundle
  mounted where the workload needs it), not a `kubectl patch` on a platform
  deployment.
- `hack/` scripts orchestrate: create the cluster, install ATE, create the
  operator-supplied Secret from a local environment variable, then `helm upgrade`.
  They do not `sed` manifests or patch Deployments.

## Conventions

- Conventional commits: `type(scope): description`. No attribution trailers.
- Comments and docs state current behaviour and the reason it is that way; no
  history, no rollout notes.
- Errors are typed sentinels (`store.ErrNotFound`, `store.ErrPolicyDenied`, …) and
  callers switch on them; never suppress a failing check to make a run pass.
- Prefer deleting an obsolete path over keeping a compatibility shim.
- Do not commit, push, tag or open a PR unless asked.
