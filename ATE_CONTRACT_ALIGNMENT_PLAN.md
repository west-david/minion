# ATE contract alignment

## Context

Assess whether Minion builds correctly on Agent Substrate and whether its implementation matches the concepts at https://ate.dev/docs/concepts/.

**Verdict: the architecture is right; several application-layer and lifecycle contracts are not.** Minion correctly treats ATE as a low-opinion actor runtime, not an agent SDK. It uses one ATE actor per OMP agent, immutable `ActorTemplate`s, a gVisor `WorkerPool`, router-mediated invocation, per-actor identity and egress, `MEMORY` snapshots, and synchronous suspend. The controller owns orchestration, lineage, policy, forge credentials, and reviews, as ATE expects.

The review covers repository source, the pinned `go.ate.dev/substrate v1.0.1` module and checkout (`20778a6dbb01f13024642851bb592bf67c9fec05`), and current ATE documentation. No version drift affects the APIs Minion uses. This is a static review; no tests or live-cluster commands ran during planning.

### Concept assessment

| ATE concept | Assessment | Evidence |
|---|---|---|
| Actors multiplexed onto workers | Correct: one actor per agent; gVisor pool; actor CPU/memory limits drive placement | `internal/ate/client.go:219-303`; `deploy/workerpool.yaml` |
| `ActorTemplate` and golden snapshot | Correct readiness and digest pinning; projected identity is re-read after golden restore. Template identity omits other immutable configuration | `internal/ate/client.go:170-303`; `internal/actor/supervisor.go:262-276` |
| Control-plane authentication and atespace authorization | Correct projected SA token, audience, serving CA, round-robin DNS, and atespace `editor` grant | `internal/ate/client.go:107-150`; `hack/lib.sh:53-110` |
| Router and request parking | Correct mTLS pod certificate, `ate-target-actor`, actor port 80, and reliance on router-driven resume. Local phase and timeout handling do not consistently match that behavior | `internal/ate/router.go:37-119`; `internal/controller/service.go:1087-1152` |
| Actor identity and credential injection | Correct actor JWT audience/subject/UID verification and placeholder-only model credential | `internal/ate/auth.go:45-130`; `internal/actor/control.go:53-87` |
| Application-owned human authorization | **Broken:** the actor-allowed host:port also serves unauthenticated operator routes | `internal/controller/http.go:27-62`; `internal/ate/client.go:373-400` |
| Suspend, snapshot, and eviction | Synchronous `MEMORY` suspend is correct; SIGTERM handling violates ATE's eviction contract by closing OMP and exiting | `internal/ate/client.go:427-439`; `cmd/minion/main.go:428-435`; `internal/actor/supervisor.go:220-230` |
| Crash and cold-boot recovery | **Broken:** failed initialization can return success on retry; reverted prompts can be marked sent on both sides without reaching OMP | `internal/actor/supervisor.go:277-362,629-766`; `internal/store/sqlite.go:923-999` |
| Application-owned lineage and registry | Correct: controller store records parentage and role registry; in-process subagents are denied | `internal/store/sqlite.go`; `internal/actor/omp.go:126-150` |
| Actor deletion and snapshot retention | `DeleteActor` is implemented but has no caller. Terminal actors and owned snapshots remain retained | `internal/ate/client.go:450-457`; `internal/controller/service.go:313-366` |

### Load-bearing findings

1. **Critical — actors can call the operator API.** The controller's sole actor egress rule permits `minion-controller...:8080`; that listener registers unauthenticated `POST /api/v1/intents`, `/resolve`, `/cancel`, `/messages`, `/suspend`, `/resume`, `/republish`, and `/promote`, plus artifact reads. ATE egress rules match host/port, not HTTP path. An actor can therefore resolve its own human intervention, steer reviewers, cancel work, submit repository intents, and invoke registry promotion. ATE explicitly assigns end-user authentication and actor-reachability decisions to the application: https://ate.dev/docs/security/security/.
2. **High — eviction loses work.** ATE signals only the actor's main process and requires that process to stay alive until the harness calls synchronous `SuspendActor`: `.ate/substrate/docs/reference/api-guide.md:702-729`. Minion instead exits. There is no actor-to-controller eviction signal and no controller reaction.
3. **High — initialization retry is false-success.** `initRun` assigns `s.run` before workspace, role, and OMP setup. A same-run retry returns `nil` immediately, so the controller can mark `AgentRunning` with no OMP process or initial prompt.
4. **High — prompt recovery can silently drop a turn.** The actor writes `sent/<id>` before `PromptAndWait`; replay treats that file as delivered even though `.done` exists separately and is never consulted. `RevertActor` can rewind the actor's inbox while the controller retains `status='sent'`; `InterruptPrompts` has no caller.
5. **Medium — local phase can diverge from ATE.** Manual resume changes phase before ATE accepts the call; resume of `CRASHED` leaves a permanent resuming loop. A transient revert failure is counted as a second crash. Public workspace reads can router-resume a suspended actor without changing its stored phase. Cancel/fail can record `Suspended` after ATE rejected suspend.
6. **Medium — operation deadlines contradict ATE deadlines.** The reconciler caps resume, initialization, and synchronous suspend at 45 seconds, while the wakeup probe alone permits 120 seconds and synchronous upload has no 45-second contract. The router's 90-second response-header timeout is also shorter than run initialization.
7. **Medium — immutable template configuration drifts.** `TemplateName` covers only image digest and size. Changes to control URL, actor audience, model endpoint, git identity, selector, mounts, or trust configuration reuse the old template.

## Approach

Implement five behavior corrections in order, keeping the focused race suite green after each. The changes are sequential because later recovery tests use the listener split and eviction fields. Template identity is independent and can land last.

### 1. Separate the operator API from the actor API

**Contract:** actors can reach only authenticated `/internal/v1/...` handlers. Operator access remains local and authorized by Kubernetes RBAC on `pods/portforward`; no `Service` exposes the operator listener.

- In `internal/controller/http.go`, replace `Service.Handler(static http.Handler)` with:
  - `func (s *Service) PublicHandler(static http.Handler) http.Handler` — registers `/api/v1/...`, `/healthz`, and the embedded UI.
  - `func (s *Service) ActorHandler() http.Handler` — registers only `/internal/v1/...`, wrapped in `authActor`/`authArtifact` as today.
  - Remove the mixed handler rather than retaining an alias. Update its only production caller in `cmd/minion/main.go` and controller tests.
- In `cmd/minion/main.go` `runServe`, run two `http.Server`s:
  - operator: existing `MINION_ADDR`, default `:8080`;
  - actor: `MINION_INTERNAL_ADDR`, default `:8081`.
  Use the same base context and shut down both during controller shutdown. Keep readiness/liveness on operator port 8080. Change the `MINION_CONTROL_URL` and `MINION_CONTROL_HOST` defaults in `runServe` to port 8081 as well as the deployment values.
- In `deploy/controller.yaml`:
  - expose container ports 8080 and 8081;
  - change the only Service port to `port: 8081`, `targetPort: 8081`;
  - set `MINION_CONTROL_URL=http://minion-controller.minion-system.svc.cluster.local:8081` and `MINION_CONTROL_HOST=minion-controller.minion-system.svc.cluster.local:8081`;
  - do not create a Service for port 8080.
- In `runUI`, port-forward `deployment/minion-controller` instead of `svc/minion-controller`; retain loopback port 8080. Replace the `--service` flag with `--deployment`, default `deployment/minion-controller`.
- Keep `internal/ate/client.go` egress rules host/port-based; the control rule now permits only the actor listener. Add no actor route to the ATE API and no path-filter assumption.
- Tests:
  - `ActorHandler` returns 404 for every public mutation route even with a valid actor token.
  - `PublicHandler` returns 404 for `/internal/v1/...` without invoking the verifier.
  - The rendered deployment contains no Service exposing 8080 and actor configuration points at 8081.

### 2. Preserve actors through ATE eviction

**Contract:** SIGTERM requests a synchronous controller-driven suspend without terminating the actor process. Eviction suspend may capture an active `MEMORY` turn; ordinary idle suspend still requires `Suspendable`.

- In `internal/actor/supervisor.go`, add guarded `evicting bool` state and:
  - `func (s *Supervisor) RequestEviction()` — sets the flag; does not close OMP, stop HTTP servers, or cancel the supervisor.
  - `func (s *Supervisor) ClearEviction()` — clears the flag.
  - Add ``EvictionRequested bool `json:"eviction_requested"` `` to actor `Snapshot`; `snapshot` fills it under the supervisor mutex.
- In `cmd/minion/main.go` `runActor`, stop using SIGTERM as the context-cancel signal. Use `signal.Notify` for SIGTERM and call `RequestEviction` for each notification. SIGINT may continue to cancel the local process context. The PID-1 process must remain in `Run` after SIGTERM.
- Add `POST /actor/v1/eviction/clear` to the supervisor's router-facing handler; it calls `ClearEviction` and returns `200 {"ok":true}`.
- Add `func (s *Service) suspendForEviction(ctx context.Context, in domain.Intent, a domain.Agent) (bool, error)` in `internal/controller/reconciler.go`:
  - read `/actor/v1/state` with the 15-second state-read context;
  - return `(false, nil)` when `EvictionRequested` is false;
  - when true, call `Runtime.Suspend` with the 35-minute synchronous-suspend context regardless of `Suspendable`, then set `AgentSuspended`, set `ActivityOffline`, append `agent_suspended` with `reason:"eviction"`, and return `(true, nil)`;
  - return errors without changing the stored phase.
- Call `suspendForEviction` at the start of the `AgentRunning` branch, before pending-prompt delivery, and return immediately when it suspended. Call it in the ready-intent cleanup path before ordinary `maybeSuspend` as well. Keep the settled/inbox/tools/outbox gate in `maybeSuspend` for ordinary idle suspension.
- In `Service.ResumeAgent` and the successful `startAgent` path, call `/actor/v1/eviction/clear` after ATE resume/run initialization and before marking `AgentRunning`. This prevents the eviction bit captured in a snapshot from causing a suspend loop after restore.
- Do not add ATE credentials or ATE API egress to the actor. The controller remains the only lifecycle writer.
- Tests:
  - SIGTERM leaves the supervisor serving `/healthz`, reports `eviction_requested=true`, and produces one synchronous fake-runtime suspend even with active work.
  - Ordinary idle suspend still refuses an unsettled actor.
  - Resume clears the flag before `AgentRunning`; a restored eviction snapshot does not suspend repeatedly.

### 3. Make initialization and prompt recovery truthful

**Contract:** `/runs` returns success only after OMP and durable prompt processing are available. Prompt delivery is at-least-once after a crash; duplicate model turns are preferable to silently dropping an operator message. Host-tool side effects remain idempotent by `tool_call_id`.

#### Initialization

- Add `runReady bool`, `lifecycleCtx context.Context`, and `promptLoopOnce sync.Once` to `Supervisor`. Initialize `lifecycleCtx` to `context.Background()` in `New` for direct unit callers; `Run` replaces it with the supervisor's own context before serving `/runs`.
- Add ``RecoveryID string `json:"recovery_id,omitempty"` `` to `domain.RunSpec`. In `startAgent`, when the stored agent enters from `AgentResuming` with an existing `ActorUID`, set it to `crash-<N>`, where N is the stored `actor_crashed` event count. Initial creation and ordinary manual resume leave it empty.
- In `initRun`, for the same intent/agent with `runReady && s.omp != nil && s.sessionID != ""`, run `recover(ctx, s.sessionID, spec.RecoveryID)` when that ID is nonempty and then return the existing session. A same-run call with `runReady=false` resumes setup instead of returning success.
- Keep `initMu` as the serialization point. On every setup error, close any partially installed OMP client and leave `runReady=false`.
- After OMP starts, finish recovery or initial-prompt persistence before starting `promptLoop`. For cold recovery, call `Control.Recover` before that persistence. Start `promptLoop` through `promptLoopOnce`, using `lifecycleCtx`, not the `/runs` request context; no setup error is allowed after the loop starts.
- Change the recovery method to `func (s *Supervisor) recover(ctx context.Context, sessionID, recoveryID string) error` and use `recovery/<recovery-id>` as its marker and `recovery-<recovery-id>` as the prompt request ID. Return marker and prompt-persistence errors. Write the marker only after the recovery prompt has been persisted. Use `spec.RecoveryID` when nonempty; for a cold recovery without a crash ID, use `cold-<session-id>`.
- Run recovery reconciliation before setting `runReady=true`, including when `s.run` was restored from a `MEMORY` snapshot and is already ready. The marker makes repeated `/runs` retries idempotent per crash. Return the actual session ID.
- A different intent/agent remains an error. Preserve projected identity re-reading on every attempt.

#### Durable actor queue

- Replace the bounded `prompts chan promptRequest` with a coalescing `promptWake chan struct{}`. The durable `inbox/` directory is the queue; there is no 64-entry in-memory admission limit.
- `enqueuePrompt` atomically writes `inbox/<request-id>.json` when absent, then signals `promptWake`. An existing file also signals the loop and returns success. Disk errors are the only admission errors.
- Implement `func (s *Supervisor) nextPrompt() (promptRequest, bool, error)` to return the oldest inbox JSON request lacking `sent/<request-id>.done`. Implement `func (s *Supervisor) promptLoop(ctx context.Context)` around that helper. When no work is available, wait on `ctx`, `promptWake`, or a two-second ticker. Start it with `promptLoopOnce.Do(func() { go s.promptLoop(s.lifecycleCtx) })`.
- Change delivery to `func (s *Supervisor) deliver(req promptRequest) error`. After a `PromptAndWait` transport/RPC error, leave the request unfinished; `promptLoop` waits two seconds before the next scan, so the actor neither hot-loops nor discards it.
- `deliver` treats only `.done` as completion. The existing `sent/<id>` file becomes an advisory started marker and is never a replay filter. Write `.done` after `PromptAndWait` returns any terminal turn result, including `completed`, `aborted`, or `error`, and return nil; a transport/RPC error leaves the request unfinished.
- `inboxPending` counts requests lacking `.done`. Remove the separate `replayInbox` pass; every loop scans durable state. Remove `promptFinished` and its `PromptResultEvent` marker write because OMP's event ID is not Minion's request ID; `deliver` already emits `minion.prompt_result` with the correct `request_id`.

#### Controller prompt state

- In `internal/store`, add `done_at TEXT` to `prompts` through `columnMigrations`.
- Replace `MarkPromptsSent` with `MarkPromptSent(ctx, agentID, requestID)` and call it only after that request's HTTP 2xx. This prevents a concurrently enqueued prompt from being marked sent without a request.
- Replace unused `InterruptPrompts` with `RequeueInFlightPrompts(ctx, agentID) ([]string, error)`: in one transaction select `status='sent'`, set those rows to `status='pending'`, and clear `sent_at`. Return their IDs for an event payload.
- In `appendEvents`, when an event has `type='minion.prompt_result'`, parse `request_id` and update that agent's prompt to `status='done'`, `done_at=<event time>` in the same transaction as the event and outbox acknowledgement. A duplicate event leaves the row done.
- Add `Recover(ctx context.Context, agentID string) error` to `actor.Control`, implemented by `HTTPControl` through authenticated `POST /internal/v1/agents/{id}/recovery`; update `fakeControl` in `internal/actor/actor_test.go`. The controller handler calls `RequeueInFlightPrompts` and appends `prompts_requeued` with the IDs.
- Call `RequeueInFlightPrompts` after a successful `RevertActor` in `handleCrash`, before `AgentResuming`. Call `Control.Recover` during cold `initRun` recovery before prompt scanning. Repeated recovery is safe because only `sent` rows transition.
- Tests:
  - Fail workspace setup once, retry `/runs`, and observe a non-empty session plus exactly one initial prompt.
  - Persist a started-but-unfinished prompt, simulate revert to the prior actor state, and observe the controller row return to pending and the actor receive the prompt after resume.
  - Restore a supervisor whose `runReady`, OMP client, and session are already populated; `/runs` with `recovery_id=crash-1` produces one reconciliation prompt, and a retry with that ID produces none.
  - Deliver a duplicate `minion.prompt_result` and verify one done transition with one acknowledged event.
  - Admit more than 64 prompts and verify every request eventually reaches scripted OMP once while no prompt remains pending.
  - Verify a same-request HTTP retry while the first turn is running does not enqueue a second model call.

### 4. Reconcile Minion phase with ATE outcomes

- In `Service.ResumeAgent`:
  - return an error wrapping `store.ErrConflict` for `AgentCrashed`; the reconciler owns revert;
  - call `Runtime.Resume` before any store phase mutation;
  - clear actor eviction state, then set `AgentRunning` and append `agent_resumed`;
  - on an ATE error, leave the prior phase unchanged.
- In `handleCrash`, distinguish a retry of the current crash from a later crash using `actor_crashed` and `actor_reverted` counts:
  - no recorded crash: append `actor_crashed`, then attempt revert;
  - more crashes than completed revert events: retry the same revert without appending another crash;
  - equal nonzero counts with ATE reporting `CRASHED`: open the second-crash intervention;
  - append `actor_reverted` and set `AgentResuming` only after `RevertActor` succeeds.
- In `syncActorState`, when an agent stored as `AgentCrashed` reports ATE `SUSPENDED`, call `RequeueInFlightPrompts`, append any missing `actor_reverted` event, and transition to `AgentResuming` so the next tick rebinds the run. This completes recovery when ATE accepted revert but the controller failed before its local writes. External suspension of an otherwise running agent remains `AgentSuspended`.
- In `Cancel` and `Fail`, query ATE state before lifecycle mutation:
  - abort only an ATE-`RUNNING` actor;
  - suspend only `RUNNING`, `SUSPENDING`, or already-`SUSPENDED` actors;
  - set local `AgentSuspended` only after success or confirmed ATE suspension;
  - leave crashed agents `AgentCrashed` without attempting abort/suspend; collect actual state, abort, and suspend errors instead of recording a false suspension.
- In `WorkspaceState`, return an error wrapping `store.ErrConflict` unless the stored agent is `AgentRunning`; a GET must not wake a suspended actor through the router.
- In `internal/ate/router.go`, copy caller headers first and set `ate-target-actor` last. Add a test proving a caller-supplied target header cannot redirect a request.
- Make ordinary suspend fail closed on unknown OMP state in `internal/actor/supervisor.go`:
  - `AgentStartEvent` sets `settled=false`; `SessionSettledEvent` sets `settled=true`;
  - a nil OMP client or `GetState` error forces `settled=false` for that snapshot instead of reusing a cached true value;
  - `Suspendable` additionally requires activity other than `thinking` and `executing`;
  - eviction remains the explicit exception and may snapshot active memory.
- Replace the 45-second `reconcileAgent` wrapper with operation-specific contexts:
  - `startAgent`: 20 minutes, covering the 120-second wakeup probe and 15-minute `/runs` budget;
  - resume and prompt delivery: 150 seconds;
  - actor state reads: 15 seconds;
  - synchronous suspend, including eviction: 35 minutes, matching ATE's 30-minute eviction budget plus request margin.
- Remove `Router.ResponseHeaderTimeout`; caller contexts provide the deadlines. Keep dial timeout and connection pooling.
- Tests:
  - resume of `AgentCrashed` does not change phase and the reconciler performs revert;
  - one `UNAVAILABLE` revert failure is retried without a second-crash intervention;
  - workspace on `AgentSuspended` returns 409 and performs no `Runtime.Invoke`;
  - cancel of an ATE-crashed actor does not record `AgentSuspended`;
  - after a settled turn, an OMP `GetState` failure during `thinking` makes `Suspendable=false`;
  - a fake slow resume beyond 45 seconds is not canceled by the reconciler;
  - routing always targets the method argument.

### 5. Version the complete immutable actor template

- In `internal/ate/client.go`, build the template once with an empty metadata name and serialize it using `proto.MarshalOptions{Deterministic:true}`. SHA-256 those bytes and use `minion-omp-<first 12 hex characters>` as the template name.
- Change `TemplateName()` to return `(string, error)`; propagate the error through `EnsureTemplate` and `CreateAgent`. Do not retain the digest/size-only naming path.
- Keep `EnsureTemplate` get-or-create semantics and golden-tag readiness check. Do not mutate an existing ATE template.
- Existing actors stay on their creation template; the derived name applies to actors created afterward. No actor migration is implicit.
- Add a table test proving identical configuration produces the same name and every `ate.Config` field rendered into the template changes it, including control URL, audience, model host/base URL/secret URI, worker selector, git identity, image, and resources.

## Critical files & anchors

- `internal/actor/supervisor.go` — `Run`, `initRun`, prompt queue, eviction state, and snapshot markers form one lifecycle state machine.
- `internal/controller/http.go` — public/internal handler registration and `authActor` establish the application trust boundary.
- `cmd/minion/main.go` — `runServe` owns both listeners; `runActor` owns PID-1 signal behavior; `runUI` owns operator access.
- `internal/store/sqlite.go` — `appendEvents`, prompt transitions, and `columnMigrations` must commit prompt completion atomically with its event.
- `internal/ate/client.go` — template construction/naming, egress rules, and lifecycle RPC modes define the ATE contract surface.

## Verification

Run from the repository root after implementation:

```sh
go test -race ./internal/store ./internal/controller ./internal/actor ./internal/ate
go test ./...
```

The named behavior tests above are required; build success alone does not prove the corrections.

Run the disposable kind stack with Docker, Go 1.27, kubectl, Bun, and `LITELLM_API_KEY` available:

```sh
./hack/up.sh
minion ui
minion list
```

Confirm operator access through deployment port-forward and inspect the Service:

```sh
kubectl -n minion-system get service minion-controller -o jsonpath='{.spec.ports}'
```

Expected: only port 8081 is exposed by the Service; the UI and CLI work on loopback 8080.

Submit and start a fixture intent:

```sh
minion submit \
  --objective "Add greet(name string) string returning Hello, <name>! and a Go test" \
  --repo fixture/repo \
  --accept "go test ./... passes"
minion list
minion show <intent-id>
```

Record a running agent's OMP session ID, then roll the WorkerPool through its declarative pod template:

```sh
kubectl -n minion-system patch workerpool minion-omp --type=merge \
  -p "{\"spec\":{\"template\":{\"annotations\":{\"minion.local/eviction-test\":\"$(date -u +%Y%m%dT%H%M%SZ)\"}}}}"
kubectl -n minion-system rollout status deployment/minion-omp --timeout=35m
minion show <intent-id>
```

Expected: the agent reaches `suspended` through a synchronous snapshot with an `agent_suspended` event and no `actor_crashed` event. Resume it:

```sh
minion resume <agent-id>
minion show <intent-id>
minion workspace <agent-id>
```

Expected: the agent returns to `running` with the same OMP session ID and its workspace remains available. The eviction flag does not trigger another suspend.

For crash recovery, the deterministic regression test is authoritative: a prompt with a controller `sent` row and no actor `.done` marker must return to `pending` after revert and produce one completed turn after recovery. A duplicate completion event must not change that result.

## Assumptions & contingencies

- **Local single-operator deployment:** Kubernetes-authenticated port-forward is the human access boundary. A shared or production deployment needs per-user operator authentication; this plan does not expose the public API through a Service or Ingress.
- **Crash delivery semantics:** prompts are at-least-once after crash/revert. A model turn can repeat when completion evidence is lost; dropping the prompt is not acceptable. Controller-mediated host tools retain their existing idempotency keys.
- **Retention:** terminal actors and snapshots remain retained. `DeleteActor` remains available for an explicit retention command; automatic deletion is not introduced.
- **Template migration:** existing actors remain bound to their creation template. If a configuration change must affect an existing actor, recreate that agent/intent rather than mutating the template.
- **Port-forward fallback:** if deployment port-forward is unavailable, select the single controller pod with `kubectl -n minion-system get pods -l app=minion-controller -o jsonpath='{.items[0].metadata.name}'` and port-forward that pod. Do not restore the public Service.
- **Cold-boot fallback:** if ATE cannot restore `MEMORY` and cold-boots from `ROOTFS`/`VOLUMES`, `initRun` recovery and controller requeue still deliver unfinished prompts; the OMP session ID may differ and the heartbeat must bind that session.
