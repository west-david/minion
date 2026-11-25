import { useEffect, useMemo, useRef, useState } from "react";
import type { Event } from "./api";
import { shortId } from "./api";

function payload(event: Event): Record<string, unknown> {
  const raw = event.payload;
  if (raw === null || raw === undefined) return {};
  if (typeof raw === "string") {
    try {
      const parsed = JSON.parse(raw);
      return typeof parsed === "object" && parsed !== null ? (parsed as Record<string, unknown>) : {};
    } catch {
      return {};
    }
  }
  return typeof raw === "object" ? (raw as Record<string, unknown>) : {};
}

function field(p: Record<string, unknown>, ...names: string[]): string {
  for (const name of names) {
    const value = p[name];
    if (typeof value === "string" && value !== "") return value;
    if (typeof value === "number") return String(value);
  }
  return "";
}

function short(sha: string): string {
  return sha.length > 8 ? sha.slice(0, 8) : sha;
}

function clip(text: string, limit: number): string {
  const flat = text.replace(/\s+/g, " ").trim();
  return flat.length > limit ? `${flat.slice(0, limit - 1)}…` : flat;
}

// contentText reads the first text block an OMP message or tool result carries.
function contentText(value: unknown): string {
  if (!Array.isArray(value)) return "";
  for (const block of value) {
    if (typeof block === "object" && block !== null && typeof (block as Record<string, unknown>).text === "string") {
      return (block as Record<string, unknown>).text as string;
    }
  }
  return "";
}

// salientArg is the one argument that says what a tool call did, in the order
// an operator scans for: the command, the path, the pattern.
function salientArg(args: unknown): string {
  if (typeof args !== "object" || args === null) return "";
  const a = args as Record<string, unknown>;
  const command = field(a, "command", "cmd");
  if (command !== "") return clip(command, 110);
  const path = field(a, "path", "file_path", "filePath", "file");
  const pattern = field(a, "pattern", "query", "objective", "url");
  if (path !== "") return pattern === "" ? clip(path, 110) : `${clip(path, 60)} · ${clip(pattern, 45)}`;
  if (pattern !== "") return clip(pattern, 110);
  return clip(JSON.stringify(a), 110);
}

export function summarize(event: Event): string {
  const p = payload(event);
  switch (event.type) {
    case "agent_spawned":
      return `${field(p, "role") || "agent"} spawned → ${clip(field(p, "objective"), 90)}`;
    case "agent_started":
      return "actor started";
    case "agent_queued":
      return `queued: ${field(p, "reason")}${field(p, "detail") ? ` (${clip(field(p, "detail"), 60)})` : ""}`;
    case "agent_steered":
      return `steer → ${clip(field(p, "message"), 110)}`;
    case "agent_activity":
      return `activity: ${field(p, "activity")}`;
    case "result_published":
      return `PR ${field(p, "pr_url") || "#" + field(p, "pr_number")} head ${short(field(p, "head_sha"))} · ${clip(field(p, "title"), 60)}`;
    case "publish_rejected":
      return `publish rejected at ${short(field(p, "head_sha"))}: ${clip(field(p, "error"), 70)}`;
    case "review_submitted":
      return `review ${field(p, "verdict")} · ${clip(field(p, "summary"), 70)}`;
    case "checks_updated":
    case "checks":
      return `${field(p, "name") || "checks"} = ${field(p, "conclusion") || field(p, "status")}`;
    case "checks_green":
      return "checks green";
    case "checks_not_configured":
      return "no checks configured for this head";
    case "intervention_opened":
      return `decision needed: ${clip(field(p, "question"), 90)}`;
    case "intervention_resolved":
      return `answered: ${clip(field(p, "answer"), 90)}`;
    case "policy_decided":
      return `${field(p, "tool")} ${field(p, "decision")}: ${field(p, "code")} ${clip(field(p, "reason"), 60)}`;
    case "ci_repair_requested":
      return `CI repair ${field(p, "round")} requested`;
    case "actor_crashed":
      return `actor crashed: ${clip(field(p, "error"), 70)}`;
    case "intent_started":
      return "intent started";
    case "intent_ready":
      return "intent ready";
    case "intent_failed":
      return `intent failed: ${clip(field(p, "reason"), 80)}`;
    case "distiller_created":
      return "distiller created";
    case "prompt_result":
      return `prompt ${field(p, "status")}${field(p, "request_id") ? ` · ${shortId(field(p, "request_id"))}` : ""}`;
    case "publish_evolution":
      return "registry proposal opened";
    case "omp.ToolExecutionStartEvent":
      return `${field(p, "toolName") || "tool"}: ${salientArg(p.args)}`;
    case "omp.ToolExecutionEndEvent": {
      const name = field(p, "toolName") || "tool";
      const error = field(p, "error");
      if (error !== "") return `${name} failed: ${clip(error, 90)}`;
      const text = contentText((p.result as Record<string, unknown> | undefined)?.content);
      return text === "" ? `${name} done` : `${name} → ${clip(text, 110)}`;
    }
    case "omp.TurnEndEvent": {
      const message = p.message as Record<string, unknown> | undefined;
      const text = contentText(message?.content);
      if (text !== "") return clip(text, 200);
      return clip(field(message ?? {}, "thinking"), 200);
    }
    case "omp.MessageEndEvent": {
      const message = p.message as Record<string, unknown> | undefined;
      const role = field(message ?? {}, "role");
      const text = contentText(message?.content);
      if (role === "user") return `prompt sent · ${clip(text, 100)}`;
      return text === "" ? `${role} message` : clip(text, 160);
    }
    default:
      return clip(JSON.stringify(p), 120);
  }
}

type Mode = "activity" | "key" | "all";

const MODES: { id: Mode; label: string }[] = [
  { id: "activity", label: "activity" },
  { id: "key", label: "key events" },
  { id: "all", label: "all events" },
];

// What a mode keeps: "activity" is what the run is doing — controller facts,
// tool calls and assistant narration; "key" drops the actor runtime entirely;
// "all" is the raw firehose, including streaming updates.
function keeps(type: string, mode: Mode): boolean {
  const runtime = type.startsWith("omp.");
  const transport = !runtime || type === "agent_activity" || type.endsWith("UpdateEvent");
  if (mode === "all") return true;
  if (mode === "key") return !transport;
  return !transport || type === "omp.ToolExecutionStartEvent" || type === "omp.TurnEndEvent";
}

type Props = {
  events: Event[];
  onSelectAgent: (agentId: string) => void;
};

// Each row is one event: a readable summary, click for the full payload, and a
// click on the agent selects it in the evidence pane.
export default function EventLog({ events, onSelectAgent }: Props) {
  const [filter, setFilter] = useState("");
  const [mode, setMode] = useState<Mode>("activity");
  const [expanded, setExpanded] = useState<number | null>(null);
  const scroller = useRef<HTMLDivElement | null>(null);
  const stick = useRef(true);

  const visible = useMemo(() => {
    const needle = filter.trim().toLowerCase();
    return events.filter((event) => {
      if (!keeps(event.type, mode)) return false;
      if (needle === "") return true;
      return (
        event.type.toLowerCase().includes(needle) ||
        event.agent_id.toLowerCase().includes(needle) ||
        summarize(event).toLowerCase().includes(needle)
      );
    });
  }, [events, filter, mode]);

  useEffect(() => {
    const element = scroller.current;
    if (element && stick.current) element.scrollTop = element.scrollHeight;
  }, [visible]);

  return (
    <div className="eventlog">
      <div className="eventlog-bar">
        <span>events · {visible.length}</span>
        {MODES.map((entry) => (
          <button
            key={entry.id}
            type="button"
            className={entry.id === mode ? "eventlog-mode current" : "eventlog-mode"}
            onClick={() => setMode(entry.id)}
            aria-pressed={entry.id === mode}
          >
            {entry.label}
          </button>
        ))}
        <input
          value={filter}
          onChange={(event) => setFilter(event.target.value)}
          placeholder="filter type, agent or text"
          aria-label="filter events by type, agent or text"
        />
      </div>
      <div
        className="eventlog-scroll"
        ref={scroller}
        onScroll={(event) => {
          const element = event.currentTarget;
          stick.current = element.scrollHeight - element.scrollTop - element.clientHeight < 24;
        }}
      >
        {visible.length === 0 ? (
          <p className="empty">
            {events.length === 0 ? "no events recorded for this intent" : "no event matches this view"}
          </p>
        ) : (
          visible.map((event) => {
            const open = expanded === event.id;
            const at = Date.parse(event.created_at);
            return (
              <div key={event.id} className="event-block">
                <div
                  className={`event${open ? " event-open" : ""}`}
                  onClick={() => setExpanded(open ? null : event.id)}
                  role="button"
                  tabIndex={0}
                  aria-expanded={open}
                  onKeyDown={(keyEvent) => {
                    if (keyEvent.key === "Enter" || keyEvent.key === " ") {
                      keyEvent.preventDefault();
                      setExpanded(open ? null : event.id);
                    }
                  }}
                >
                  <span className="event-time">
                    {Number.isNaN(at) ? "--:--:--" : new Date(at).toLocaleTimeString([], { hour12: false })}
                  </span>
                  {event.agent_id === "" ? (
                    <span className="event-agent">—</span>
                  ) : (
                    <button
                      type="button"
                      className="event-agent event-agent-link"
                      onClick={(clickEvent) => {
                        clickEvent.stopPropagation();
                        onSelectAgent(event.agent_id);
                      }}
                      title={`select agent ${event.agent_id}`}
                    >
                      {shortId(event.agent_id)}
                    </button>
                  )}
                  <span className={`event-type quality-${event.source_quality}`}>
                    {event.type.replace(/^omp\./, "")}
                  </span>
                  {open ? (
                    <pre className="event-payload-open">{JSON.stringify(payload(event), null, 2)}</pre>
                  ) : (
                    <span className="event-payload">{summarize(event)}</span>
                  )}
                </div>
              </div>
            );
          })
        )}
      </div>
    </div>
  );
}
