import { useEffect, useMemo, useRef, useState } from "react";
import type { Event } from "./api";
import { shortId } from "./api";

function clock(iso: string): string {
  const parsed = Date.parse(iso);
  if (Number.isNaN(parsed)) return "--:--:--";
  return new Date(parsed).toISOString().slice(11, 19);
}

function render(payload: unknown): string {
  if (payload === null || payload === undefined) return "";
  if (typeof payload === "string") {
    try {
      return JSON.stringify(JSON.parse(payload), null, 2);
    } catch {
      return payload;
    }
  }
  return JSON.stringify(payload, null, 2);
}

type Props = {
  events: Event[];
  onSelectAgent: (agentId: string) => void;
};

// Each row is one event. A click opens its full payload; the agent column is a
// button that selects that agent, so the evidence pane follows the log.
export default function EventLog({ events, onSelectAgent }: Props) {
  const [filter, setFilter] = useState("");
  const [expanded, setExpanded] = useState<number | null>(null);
  const scroller = useRef<HTMLDivElement | null>(null);
  const stick = useRef(true);

  const visible = useMemo(() => {
    const needle = filter.trim().toLowerCase();
    if (needle === "") return events;
    return events.filter(
      (event) => event.type.toLowerCase().includes(needle) || event.agent_id.toLowerCase().includes(needle),
    );
  }, [events, filter]);

  useEffect(() => {
    const element = scroller.current;
    if (element && stick.current) element.scrollTop = element.scrollHeight;
  }, [visible]);

  return (
    <div className="eventlog">
      <div className="eventlog-bar">
        <span>events · {visible.length}</span>
        <input
          value={filter}
          onChange={(event) => setFilter(event.target.value)}
          placeholder="filter type or agent"
          aria-label="filter events by type or agent"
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
                  <span className="event-time">{clock(event.created_at)}</span>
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
                  <span className={`event-type quality-${event.source_quality}`}>{event.type}</span>
                  <span className={`event-payload${open ? " event-payload-open" : ""}`}>{render(event.payload)}</span>
                </div>
              </div>
            );
          })
        )}
      </div>
    </div>
  );
}
