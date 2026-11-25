// Client for the controller API and the intent event stream. This module holds
// no DOM state: components own rendering, App owns the reducer.

export type IntentPhase =
  | "queued"
  | "running"
  | "blocked"
  | "ready"
  | "failed"
  | "cancelled";

export type AgentPhase =
  | "pending"
  | "resuming"
  | "running"
  | "suspending"
  | "suspended"
  | "deleting"
  | "deleted"
  | "crashed";

export type AgentActivity =
  | "idle"
  | "thinking"
  | "executing"
  | "waiting_for_input"
  | "blocked"
  | "completed"
  | "limits_exceeded"
  | "offline";

export type Role = "coordinator" | "coder" | "reviewer" | "distiller";

export type SourceQuality = "system" | "attested" | "self_reported";

export type Limits = {
  max_agents: number;
  max_depth: number;
  max_cost_usd: number;
  deadline: string;
  max_ci_repairs: number;
};

export type Intent = {
  id: string;
  objective: string;
  repo: string;
  base_branch: string;
  acceptance: string[];
  distill: boolean;
  limits: Limits;
  phase: IntentPhase;
  cost_usd: number;
  reason: string;
  created_at: string;
  updated_at: string;
};

export type Agent = {
  id: string;
  intent_id: string;
  parent_agent_id: string | null;
  review_of: string | null;
  depth: number;
  role: Role;
  template: string;
  phase: AgentPhase;
  activity: AgentActivity;
  actor_uid: string;
  omp_session_id: string;
  branch: string;
  pr_url: string;
  head_sha: string;
  cost_usd: number;
  ci_repairs: number;
  review_round: number;
  objective: string;
  created_at: string;
  updated_at: string;
  last_heartbeat_at?: string;
  last_event_at?: string;
  waiting_for?: string;
};

export type Event = {
  id: number;
  event_uid: string;
  intent_id: string;
  agent_id: string;
  type: string;
  source_quality: SourceQuality;
  payload: unknown;
  created_at: string;
};

export type Artifact = {
  id: string;
  intent_id: string;
  agent_id: string;
  kind: string;
  name: string;
  path: string;
  sha256: string;
  content_type: string;
  size: number;
};

export type Intervention = {
  id: string;
  intent_id: string;
  agent_id: string;
  question: string;
  context: string;
  status: "open" | "resolved";
  answer: string;
  created_at: string;
  resolved_at: string;
};

export type Result = {
  id: string;
  intent_id: string;
  agent_id: string;
  summary: string;
  title: string;
  head_sha: string;
  evidence: unknown;
};

export type Proposal = {
  id: string;
  intent_id: string;
  agent_id: string;
  kind: string;
  name: string;
  branch: string;
  pr_url: string;
  head_sha: string;
  status: string;
};

export type Snapshot = {
  intent: Intent;
  agents: Agent[];
  events: Event[];
  artifacts: Artifact[];
  interventions: Intervention[];
  results: Result[];
  proposals: Proposal[];
};

export type SubmitInput = {
  objective: string;
  repo: string;
  base_branch: string;
  acceptance: string[];
  distill: boolean;
};

export type EventHolder = { events: Event[] };

/** The controller is the single writer of these records; this client checks
 * the envelope shape and trusts the field types inside it. */
function asArray<T>(value: unknown): T[] {
  return Array.isArray(value) ? (value as T[]) : [];
}

export class ApiError extends Error {
  readonly status: number;

  constructor(status: number, message: string) {
    super(message);
    this.name = "ApiError";
    this.status = status;
  }
}

const INTENTS_PATH = "/api/v1/intents";

async function readBody(controller: Response): Promise<unknown> {
  const text = await controller.text();
  if (text === "") return null;
  try {
    return JSON.parse(text) as unknown;
  } catch {
    return text;
  }
}

function errorMessage(data: unknown, status: number): string {
  if (data !== null && typeof data === "object" && "error" in data) {
    if (typeof data.error === "string" && data.error !== "") return data.error;
  }
  return `request failed with status ${status}`;
}

async function send(path: string, method: "GET" | "POST", body?: unknown): Promise<unknown> {
  const init: RequestInit = { method };
  if (body !== undefined) {
    init.headers = { "content-type": "application/json" };
    init.body = JSON.stringify(body);
  } else {
    init.headers = { accept: "application/json" };
  }
  let res: Response;
  try {
    res = await fetch(path, init);
  } catch (err) {
    const reason = err instanceof Error ? err.message : String(err);
    throw new ApiError(0, `controller unreachable: ${reason}`);
  }
  const data = await readBody(res);
  if (!res.ok) throw new ApiError(res.status, errorMessage(data, res.status));
  return data;
}

export async function post(path: string, body?: unknown): Promise<void> {
  await send(path, "POST", body);
}

export async function listIntents(): Promise<Intent[]> {
  const data = await send(INTENTS_PATH, "GET");
  if (data === null || typeof data !== "object" || !("intents" in data)) {
    throw new ApiError(0, "intent list response is missing intents");
  }
  return asArray<Intent>(data.intents);
}

export async function snapshot(intentId: string): Promise<Snapshot> {
  const data = await send(`${INTENTS_PATH}/${encodeURIComponent(intentId)}`, "GET");
  if (data === null || typeof data !== "object" || !("intent" in data)) {
    throw new ApiError(0, "intent snapshot response is missing intent");
  }
  const intent = data.intent as Intent; // envelope checked above; see asArray
  if (intent === null || typeof intent !== "object" || typeof intent.id !== "string") {
    throw new ApiError(0, "intent snapshot response carries no intent id");
  }
  return {
    intent,
    agents: "agents" in data ? asArray<Agent>(data.agents) : [],
    events: "events" in data ? asArray<Event>(data.events) : [],
    artifacts: "artifacts" in data ? asArray<Artifact>(data.artifacts) : [],
    interventions: "interventions" in data ? asArray<Intervention>(data.interventions) : [],
    results: "results" in data ? asArray<Result>(data.results) : [],
    proposals: "proposals" in data ? asArray<Proposal>(data.proposals) : [],
  };
}

export async function submitIntent(input: SubmitInput): Promise<{ id: string }> {
  const data = await send(INTENTS_PATH, "POST", input);
  if (data !== null && typeof data === "object") {
    if ("id" in data && typeof data.id === "string") return { id: data.id };
    if ("intent" in data) {
      const intent = data.intent;
      if (intent !== null && typeof intent === "object" && "id" in intent && typeof intent.id === "string") {
        return { id: intent.id };
      }
    }
  }
  throw new ApiError(0, "intent submission response is missing the intent id");
}

// applyEvent inserts one streamed event into a read model sorted by event id.
// Replayed ids are ignored, so an SSE reconnect can resend without duplicates.
// Only the event list is touched: a late event about a removed agent must not
// delete the agent from the snapshot.
export function applyEvent<S extends EventHolder>(state: S, event: Event): S {
  const events = state.events;
  for (let i = events.length - 1; i >= 0; i -= 1) {
    const id = events[i].id;
    if (id === event.id) return state;
    if (id < event.id) {
      const next = events.slice(0, i + 1).concat(event, events.slice(i + 1));
      return { ...state, events: next } as S;
    }
  }
  return { ...state, events: [event, ...events] } as S;
}

export function mergeEvents(base: Event[], incoming: Event[]): Event[] {
  return incoming.reduce<Event[]>((acc, event) => applyEvent({ events: acc }, event).events, base);
}

export function maxEventId(events: Event[]): number {
  let max = 0;
  for (const event of events) {
    if (event.id > max) max = event.id;
  }
  return max;
}

export function shortId(id: string | null | undefined): string {
  if (!id) return "------";
  return id.length > 6 ? id.slice(-6) : id;
}

// subscribe keeps one EventSource per intent and reopens it with the last
// received event id as the `after` query. EventSource cannot set request
// headers, so the query parameter is the reconnect cursor; the server also
// accepts `Last-Event-ID` from clients that can set it.
export function subscribe(
  intentId: string,
  lastEventId: string | null,
  onEvent: (event: Event) => void,
  onError: (err: Error) => void,
): () => void {
  const base = `${INTENTS_PATH}/${encodeURIComponent(intentId)}/events`;
  let cursor = lastEventId ?? "";
  let stopped = false;
  let source: EventSource | null = null;
  let timer: ReturnType<typeof setTimeout> | null = null;
  let attempt = 0;

  const open = (): void => {
    if (stopped) return;
    const next = new EventSource(cursor === "" ? base : `${base}?after=${encodeURIComponent(cursor)}`);
    source = next;
    next.onopen = () => {
      attempt = 0;
    };
    next.onmessage = (message: MessageEvent<string>) => {
      let event: Event;
      try {
        event = JSON.parse(message.data) as Event;
      } catch {
        onError(new Error("event stream delivered a malformed frame"));
        return;
      }
      const framed = message.lastEventId !== "" ? message.lastEventId : String(event.id);
      if (framed !== "") cursor = framed;
      attempt = 0;
      onEvent(event);
    };
    next.onerror = () => {
      next.close();
      if (source === next) source = null;
      if (stopped) return;
      attempt += 1;
      onError(new Error("event stream interrupted; reconnecting"));
      timer = setTimeout(open, Math.min(1000 * attempt, 8000));
    };
  };

  open();

  return () => {
    stopped = true;
    if (source) {
      source.close();
      source = null;
    }
    if (timer !== null) {
      clearTimeout(timer);
      timer = null;
    }
  };
}
