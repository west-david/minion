# minion

An agent stack for repository objectives. A human submits an intent — objective,
repository, acceptance criteria, budget — and Minion runs a tree of Agent
Substrate actors, each an OMP session in its own gVisor sandbox, until every
gate holds. The result is draft pull requests and, optionally, one proposal for
the registry that made the run possible. A human merges.

## Shape

- **Controller** (Go, single replica, SQLite on a PVC). The only writer of
  intent and agent state, the only component with forge credentials, and the
  only thing that calls ATE lifecycle RPCs. It serves two listeners: the
  operator API and UI on 8080, reached only through `minion ui`'s port-forward,
  and the authenticated actor API on 8081, the only port a Service exposes. An
  ATE egress rule matches host and port rather than path, so the port is the
  boundary.
- **Actors** (`minion actor` in a pinned image). One per agent, each with a
  durable directory, an OMP RPC session, and a fixed role allowlist. Actors
  reach the controller's actor listener and the model gateway; nothing else.
- **Registry** (`registry/`). Role templates and prompts, embedded as built-ins
  and overlaid by a registry repository's default branch. A distiller may
  propose one new skill or template; it takes effect only after a human merges.
- **UI** (`web/`, React + Vite, embedded). Lineage, event console, evidence and
  the intervention inbox. Served by the controller, reached through
  `minion ui` (a loopback port-forward).

```
intent ──> coordinator ──spawn──> coder ──publish──> draft PR
                                    │
                                    └──review──> reviewer ──approve + green checks
                                                        │
                              complete_intent ──────────┘──> intent ready
                                                        └──> distiller (optional)
```

## Hard rules

These are enforced in code, not convention:

- Budget, depth, agent count and deadline are checked in one `BEGIN IMMEDIATE`
  transaction at spawn, so concurrent children cannot both take the last slot.
- A spawn retry is keyed by its tool-call id: a lost response returns the
  existing child, never a duplicate.
- A prompt is done only when the actor reported a result for that request.
  Delivery is at-least-once across a crash: a revert requeues every prompt the
  controller counted as delivered, so a lost turn repeats rather than
  disappearing. A retry of the same request while its turn is still running
  reaches the model once.
- Only a coder may publish a result; only an assigned reviewer may review it;
  only the root coordinator may complete an intent. The token names the actor,
  never the request body.
- A review is bound to one head SHA. A new head invalidates it by construction:
  reviews and checks are keyed by `(agent, sha)`.
- `intent ready` requires a stored result, an approving review at the current
  head, and a non-empty green check set at that head. `neutral` and `skipped`
  are not success. A repository with no checks opens an intervention instead.
- Actors have no forge credential and no forge egress rule. Their allowlist
  excludes `task` and `eval`, the config denies both, and the process runs with
  `PI_PY=0`/`PI_JS=0`, so an in-process subagent cannot stand in for an ATE
  actor.
- Suspend is synchronous and, for an idle checkpoint, only happens when OMP is
  settled, the inbox is empty, no host tool is running, and the outbox is
  acknowledged. An ATE eviction is the exception: SIGTERM asks the controller
  for a suspend and the actor keeps serving until the snapshot is taken, so a
  turn in flight is captured instead of lost. A resume clears the request before
  the agent is running again.
- The controller reconciles crashes from the platform's state, not its own
  guess: a revert the platform completed is finished even if the controller
  died before recording it, and a revert failure is retried without counting a
  second crash.
- A duplicate spawn is refused: an exact repeat of an objective returns the
  live child, and a paraphrase that normalises to the same branch slug is
  denied with `duplicate_spawn`, so one task never costs two actors.
- Pending parent wakeups are rebuilt from the store on every tick. The
  coalescing timer only shortens the wait; a rollout loses nothing.

## Local run

Prerequisites: Docker, Go 1.27+, kubectl, Bun, and a `LITELLM_API_KEY`.

```sh
./hack/up.sh                       # kind + ATE v1.0.1 + controller (forge=fixture)

minion submit \
  --objective "Add greet(name string) string returning Hello, <name>! and a Go test" \
  --repo fixture/repo \
  --accept "go test ./... passes" \
  --distill

minion watch <intent-id>
minion ui                          # http://localhost:8080
```

A run may carry a ticket key: `--ticket BULL-71000`. The key is intent
metadata, not a formatting rule — it travels into every actor's run context as
`- jira key: BULL-71000` and nothing else in the controller acts on it. Whether
commit subjects and PR titles must cite it is a repository convention, so it
belongs to the registry prompt (the ruleset), not to the controller.

`hack/up.sh` resolves Agent Substrate at exactly `v1.0.1`: a clean checkout at
that tag is reused, otherwise it is cloned to `.ate/substrate`. It never
rewrites an existing checkout. Teardown is explicit: `./hack/down.sh` deletes
the kind cluster and with it the fixture state and actor snapshots.

Forge backends: `MINION_FORGE=fixture` (default, no external writes) or
`github` with `GH_TOKEN` and `MINION_REGISTRY_REPO`. In fixture mode a
controllable `fixture/test` check turns green only after a reviewer approves,
and `minion promote` is the one merge Minion performs — against the fixture
registry, on explicit request.

## Development

```sh
go test -race ./internal/store ./internal/controller ./internal/actor ./internal/forge ./internal/registry
go test ./...
cd web && bun install && bun run test && bun run build
```

The focused suite covers spawn idempotency and budget races, role
authorization, the completion gates, draft-only pull requests, a scripted OMP
process for prompt dedupe and outbox replay after a cold restart, and registry
proposal boundaries.
