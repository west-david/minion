import { useEffect, useMemo, useRef, useState } from "react";
import type { Event } from "./api";
import { shortId } from "./api";

const PREVIEW_CHARS = 160;

function clock(iso: string): string {
  const parsed = Date.parse(iso);
  if (Number.isNaN(parsed)) return "--:--:--";
  return new Date(parsed).toISOString().slice(11, 19);
}

function summarize(payload: unknown): string {
  if (payload === null || payload === undefined) return "";
  const text = typeof payload === "string" ? payload : JSON.stringify(payload);
  return text.replace(/\s+/g, " ").slice(0, PREVIEW_CHARS);
}

type Props = { events: Event[] };

export default function EventLog({ events }: Props) {
  const [filter, setFilter] = useState("");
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
            const preview = summarize(event.payload);
            return (
              <div className="event" key={event.id}>
                <span className="event-time">{clock(event.created_at)}</span>
                <span className="event-agent">{shortId(event.agent_id)}</span>
                <span className={`event-type quality-${event.source_quality}`}>{event.type}</span>
                <span className="event-payload" title={preview}>
                  {preview}
                </span>
              </div>
            );
          })
        )}
      </div>
    </div>
  );
}
