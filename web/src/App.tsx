import { useCallback, useEffect, useMemo, useReducer, useState } from "react";
import type { Agent, Event, Intent, IntentPhase, Intervention, Snapshot } from "./api";
import {
  applyEvent,
  listIntents,
  mergeEvents,
  post,
  shortId,
  snapshot as fetchSnapshot,
  subscribe,
} from "./api";
import Lineage, { type LineageTone } from "./Lineage";
import EventLog from "./EventLog";
import EvidencePane from "./EvidencePane";
import InterventionInbox from "./InterventionInbox";

type Route = { kind: "list" } | { kind: "intent"; id: string };

type State = {
  route: Route;
  intents: Intent[];
  snapshot: Snapshot | null;
  events: Event[];
  error: string | null;
  loading: boolean;
};

type Action =
  | { type: "route"; route: Route }
  | { type: "intents"; intents: Intent[] }
  | { type: "snapshot"; snapshot: Snapshot }
  | { type: "event"; event: Event }
  | { type: "error"; error: string }
  | { type: "clear-error" };

const EMPTY_AGENTS: Agent[] = [];
const EMPTY_INTERVENTIONS: Intervention[] = [];
const LIST_ROUTE: Route = { kind: "list" };
const REFRESH_DELAY_MS = 400;

function parseRoute(pathname: string): Route {
  const match = /^\/intents\/([^/]+)\/?$/.exec(pathname);
  if (!match) return LIST_ROUTE;
  try {
    return { kind: "intent", id: decodeURIComponent(match[1]) };
  } catch {
    return LIST_ROUTE;
  }
}

function reducer(state: State, action: Action): State {
  switch (action.type) {
    case "route": {
      const same =
        action.route.kind === state.route.kind &&
        (action.route.kind === "list" ||
          (state.route.kind === "intent" && state.route.id === action.route.id));
      if (same) return state;
      return {
        ...state,
        route: action.route,
        snapshot: null,
        events: [],
        error: null,
        loading: action.route.kind === "intent",
      };
    }
    case "intents":
      return { ...state, intents: action.intents, loading: false };
    case "snapshot":
      return {
        ...state,
        snapshot: action.snapshot,
        events: mergeEvents(state.events, action.snapshot.events),
        error: null,
        loading: false,
      };
    case "event":
      return applyEvent(state, action.event);
    case "error":
      return { ...state, error: action.error, loading: false };
    case "clear-error":
      return { ...state, error: null };
  }
}

function phaseTone(phase: IntentPhase): LineageTone {
  switch (phase) {
    case "running":
    case "ready":
      return "ok";
    case "queued":
    case "blocked":
      return "wait";
    case "failed":
    case "cancelled":
      return "fail";
    default:
      return "idle";
  }
}

function initialState(): State {
  return {
    route: parseRoute(window.location.pathname),
    intents: [],
    snapshot: null,
    events: [],
    error: null,
    loading: true,
  };
}

export default function App() {
  const [state, dispatch] = useReducer(reducer, undefined, initialState);
  const [selectedId, setSelectedId] = useState<string | null>(null);
  const intentId = state.route.kind === "intent" ? state.route.id : null;

  const navigate = useCallback((path: string) => {
    if (path === window.location.pathname) return;
    window.history.pushState(null, "", path);
    dispatch({ type: "route", route: parseRoute(path) });
  }, []);

  useEffect(() => {
    const onPopState = () => dispatch({ type: "route", route: parseRoute(window.location.pathname) });
    window.addEventListener("popstate", onPopState);
    return () => window.removeEventListener("popstate", onPopState);
  }, []);

  useEffect(() => {
    let cancelled = false;
    void (async () => {
      try {
        const intents = await listIntents();
        if (!cancelled) dispatch({ type: "intents", intents });
      } catch (err) {
        if (!cancelled) dispatch({ type: "error", error: err instanceof Error ? err.message : String(err) });
      }
    })();
    return () => {
      cancelled = true;
    };
  }, []);

  useEffect(() => {
    if (intentId === null) return;
    let cancelled = false;
    let stopStream: () => void = () => {};
    let refreshTimer: ReturnType<typeof setTimeout> | null = null;
    let cursor = 0;

    const load = async (): Promise<void> => {
      try {
        const snap = await fetchSnapshot(intentId);
        if (cancelled) return;
        cursor = snap.events.reduce((max, event) => (event.id > max ? event.id : max), cursor);
        dispatch({ type: "snapshot", snapshot: snap });
      } catch (err) {
        if (!cancelled) dispatch({ type: "error", error: err instanceof Error ? err.message : String(err) });
      }
    };

    void load().then(() => {
      if (cancelled) return;
      stopStream = subscribe(
        intentId,
        cursor > 0 ? String(cursor) : null,
        (event) => {
          dispatch({ type: "event", event });
          if (refreshTimer !== null) clearTimeout(refreshTimer);
          refreshTimer = setTimeout(() => {
            refreshTimer = null;
            void load();
          }, REFRESH_DELAY_MS);
        },
        (err) => dispatch({ type: "error", error: err.message }),
      );
    });

    return () => {
      cancelled = true;
      stopStream();
      if (refreshTimer !== null) {
        clearTimeout(refreshTimer);
        refreshTimer = null;
      }
    };
  }, [intentId]);

  useEffect(() => {
    setSelectedId(null);
  }, [intentId]);

  const reload = useCallback(async (): Promise<void> => {
    if (intentId === null) return;
    try {
      dispatch({ type: "snapshot", snapshot: await fetchSnapshot(intentId) });
    } catch (err) {
      dispatch({ type: "error", error: err instanceof Error ? err.message : String(err) });
    }
  }, [intentId]);

  const handleResolve = useCallback(
    async (interventionId: string, answer: string): Promise<void> => {
      if (intentId === null) return;
      try {
        await post(`/api/v1/intents/${encodeURIComponent(intentId)}/resolve`, {
          intervention_id: interventionId,
          answer,
        });
        dispatch({ type: "clear-error" });
        await reload();
      } catch (err) {
        dispatch({ type: "error", error: err instanceof Error ? err.message : String(err) });
        throw err;
      }
    },
    [intentId, reload],
  );

  const handleMessage = useCallback(
    async (agentId: string, message: string): Promise<void> => {
      try {
        await post(`/api/v1/agents/${encodeURIComponent(agentId)}/messages`, { message });
        dispatch({ type: "clear-error" });
        await reload();
      } catch (err) {
        dispatch({ type: "error", error: err instanceof Error ? err.message : String(err) });
        throw err;
      }
    },
    [reload],
  );

  const handleLifecycle = useCallback(
    async (agentId: string, action: "suspend" | "resume"): Promise<void> => {
      try {
        await post(`/api/v1/agents/${encodeURIComponent(agentId)}/${action}`);
        dispatch({ type: "clear-error" });
        await reload();
      } catch (err) {
        dispatch({ type: "error", error: err instanceof Error ? err.message : String(err) });
      }
    },
    [reload],
  );

  const agents = state.snapshot?.agents ?? EMPTY_AGENTS;
  const rootAgent = useMemo(
    () => agents.find((agent) => agent.parent_agent_id === null) ?? agents[0] ?? null,
    [agents],
  );
  const selectedAgent = useMemo(
    () => agents.find((agent) => agent.id === selectedId) ?? rootAgent,
    [agents, selectedId, rootAgent],
  );
  const agentArtifacts = useMemo(
    () => (state.snapshot?.artifacts ?? []).filter((artifact) => artifact.agent_id === selectedAgent?.id),
    [state.snapshot, selectedAgent],
  );
  const agentResults = useMemo(
    () => (state.snapshot?.results ?? []).filter((result) => result.agent_id === selectedAgent?.id),
    [state.snapshot, selectedAgent],
  );
  const interventions = state.snapshot?.interventions ?? EMPTY_INTERVENTIONS;

  return (
    <div className="app">
      <header className="topbar">
        <a
          className="brand"
          href="/"
          onClick={(event) => {
            event.preventDefault();
            navigate("/");
          }}
        >
          minion
        </a>
        {state.snapshot ? (
          <>
            <span className={`badge tone-${phaseTone(state.snapshot.intent.phase)}`}>
              {state.snapshot.intent.phase}
            </span>
            <span className="objective" title={state.snapshot.intent.objective}>
              {state.snapshot.intent.objective}
            </span>
            <span className="meta">
              {state.snapshot.intent.repo}@{state.snapshot.intent.base_branch}
            </span>
            <span className="meta">
              ${state.snapshot.intent.cost_usd.toFixed(2)} / $
              {state.snapshot.intent.limits.max_cost_usd.toFixed(2)}
            </span>
            <span className="meta">
              {state.snapshot.agents.length}/{state.snapshot.intent.limits.max_agents} agents
            </span>
          </>
        ) : (
          <span className="meta">
            {state.route.kind === "list"
              ? state.loading
                ? "loading intent index"
                : "intent index"
              : state.error !== null
                ? "intent not loaded"
                : "loading"}
          </span>
        )}
        <span className="spacer" />
        {state.error !== null ? (
          <>
            <span className="topbar-error" title={state.error}>
              {state.error}
            </span>
            <button type="button" onClick={() => dispatch({ type: "clear-error" })}>
              dismiss
            </button>
          </>
        ) : null}
      </header>

      <nav className="nav">
        <h2>intents</h2>
        {state.intents.length === 0 ? (
          <p className="empty">
            {state.loading ? "loading intent list" : "no intent submitted yet; run minion submit in a terminal"}
          </p>
        ) : (
          <ul>
            {state.intents.map((intent) => (
              <li key={intent.id}>
                <a
                  href={`/intents/${intent.id}`}
                  className={intent.id === intentId ? "current" : ""}
                  onClick={(event) => {
                    event.preventDefault();
                    navigate(`/intents/${intent.id}`);
                  }}
                >
                  <span className={`dot tone-${phaseTone(intent.phase)}`} />
                  <span className="nav-id">{shortId(intent.id)}</span>
                  <span className="nav-objective">{intent.objective}</span>
                </a>
              </li>
            ))}
          </ul>
        )}
      </nav>

      <section className="stage">
        <InterventionInbox interventions={interventions} onResolve={handleResolve} />
        {state.route.kind === "list" ? (
          state.intents.length === 0 ? (
            <p className="empty">
              {state.loading
                ? "loading intent index"
                : "the intent list is empty; submit an objective with minion submit"}
            </p>
          ) : (
            <table className="intents">
              <thead>
                <tr>
                  <th>intent</th>
                  <th>phase</th>
                  <th>objective</th>
                  <th>repo</th>
                  <th>cost</th>
                </tr>
              </thead>
              <tbody>
                {state.intents.map((intent) => (
                  <tr key={intent.id} onClick={() => navigate(`/intents/${intent.id}`)}>
                    <td>
                      <a
                        href={`/intents/${intent.id}`}
                        onClick={(event) => {
                          event.preventDefault();
                          navigate(`/intents/${intent.id}`);
                        }}
                      >
                        {shortId(intent.id)}
                      </a>
                    </td>
                    <td className={`tone-text tone-${phaseTone(intent.phase)}`}>{intent.phase}</td>
                    <td>{intent.objective}</td>
                    <td>{intent.repo}</td>
                    <td>${intent.cost_usd.toFixed(2)}</td>
                  </tr>
                ))}
              </tbody>
            </table>
          )
        ) : state.snapshot !== null ? (
          <Lineage agents={agents} selectedId={selectedAgent?.id ?? null} onSelect={setSelectedId} />
        ) : (
          <p className="empty">
            {state.error !== null ? "the intent snapshot could not be loaded" : "loading intent snapshot"}
          </p>
        )}
      </section>

      <EvidencePane
        key={selectedAgent?.id ?? "none"}
        agent={selectedAgent}
        artifacts={agentArtifacts}
        results={agentResults}
        onSuspend={(agentId) => void handleLifecycle(agentId, "suspend")}
        onResume={(agentId) => void handleLifecycle(agentId, "resume")}
        onMessage={handleMessage}
      />

      <section className="console">
        {state.snapshot !== null ? (
          <EventLog events={state.events} onSelectAgent={setSelectedId} />
        ) : (
          <p className="empty">select an intent to watch its durable event log</p>
        )}
      </section>
    </div>
  );
}
