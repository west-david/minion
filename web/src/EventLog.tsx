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

// summarize turns an event into the one line an operator needs: what happened,
// to whom, with the value that matters. Raw JSON is one click away.
export function summarize(event: Event): string {
  const p = payload(event);
  switch (event.type) {
    case "agent_spawned":
      return `${field(p, "role") || "agent"} ${shortId(field(p, "parent_agent_id"))} → ${clip(field(p, "objective"), 80)}`;
    case "agent_started":
      return "actor started";
    case "agent_queued":
      return `queued: ${field(p, "reason")}${field(p, "detail") ? ` (${clip(field(p, "detail"), 60)})` : ""}`;
    case "agent_steered":
      return `steered: ${clip(field(p, "message"), 80)}`;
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
      return `decision needed: ${clip(field(p, "question"), 80)}`;
    case "intervention_resolved":
      return `answered: ${clip(field(p, "answer"), 80)}`;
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
    default:
      return clip(JSON.stringify(p), 120);
  }
}

type Props = {
  events: Event[];
  onSelectAgent: (agentId: string) => void;
};

// Each row is one event: a readable summary, click for the full payload, and a
// click on the agent selects it in the evidence pane.
export default function EventLog({ events, onSelectAgent }: Props) {
  const [filter, setFilter] = useState("");
  const [all, setAll] = useState(false);
  const [expanded, setExpanded] = useState<number | null>(null);
  const scroller = useRef<HTMLDivElement | null>(null);
  const stick = useRef(true);

  const visible = useMemo(() => {
    const needle = filter.trim().toLowerCase();
    return events.filter((event) => {
      // Transport frames are how the actor talks to its runtime, not what the
      // run did: hidden unless the operator asks for the raw firehose.
      const transport = event.type.startsWith("omp.") || event.type === "agent_activity";
      if (!all && transport) return false;
      if (needle === "") return true;
      return (
        event.type.toLowerCase().includes(needle) ||
        event.agent_id.toLowerCase().includes(needle) ||
        summarize(event).toLowerCase().includes(needle)
      );
    });
  }, [events, filter, all]);

  useEffect(() => {
    const element = scroller.current;
    if (element && stick.current) element.scrollTop = element.scrollHeight;
  }, [visible]);

  return (
    <div className="eventlog">
      <div className="eventlog-bar">
        <span>events · {visible.length}</span>
        <button type="button" onClick={() => setAll(!all)} aria-pressed={all}>
          {all ? "all events" : "key events"}
        </button>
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
            {events.length === 0 ? "no events recorded for this intent" : "no event matches the filter"}
          </p>
        ) : (
          visible.map((event) => {
            const open = expanded === event.id;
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
                    {(() => {
                      const at = Date.parse(event.created_at);
                      return Number.isNaN(at) ? "--:--:--" : new Date(at).toLocaleTimeString([], { hour12: false });
                    })()}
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
