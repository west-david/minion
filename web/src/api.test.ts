import { describe, expect, test } from "bun:test";
import type { Agent, Event } from "./api";
import { applyEvent, mergeEvents } from "./api";

function event(id: number, overrides: Partial<Event> = {}): Event {
  return {
    id,
    event_uid: `ev-${id}`,
    intent_id: "in-1",
    agent_id: "ag-root",
    type: "agent_phase",
    source_quality: "system",
    payload: { phase: "running" },
    created_at: "2026-11-24T10:00:00Z",
    ...overrides,
  };
}

const agent: Agent = {
  id: "ag-root",
  intent_id: "in-1",
  parent_agent_id: null,
  review_of: null,
  depth: 0,
  role: "coordinator",
  template: "coordinator",
  phase: "running",
  activity: "thinking",
  actor_uid: "actor-1",
  omp_session_id: "session-1",
  branch: "",
  pr_url: "",
  head_sha: "",
  cost_usd: 0,
  ci_repairs: 0,
  review_round: 0,
  objective: "ship the feature",
  created_at: "2026-11-24T10:00:00Z",
  updated_at: "2026-11-24T10:00:00Z",
};

function state(events: Event[] = []) {
  return { events, agents: [agent] };
}

describe("applyEvent", () => {
  test("ignores replayed ids so a reconnect keeps one copy of each event", () => {
    let view = state();
    for (const id of [1, 2, 3, 2, 3, 4]) view = applyEvent(view, event(id));
    expect(view.events.map((item) => item.id)).toEqual([1, 2, 3, 4]);
  });

  test("keeps events ordered by id when frames arrive out of order", () => {
    let view = state();
    for (const id of [3, 1, 4, 2]) view = applyEvent(view, event(id));
    expect(view.events.map((item) => item.id)).toEqual([1, 2, 3, 4]);
    expect(view.events[0].event_uid).toBe("ev-1");
    expect(view.events[3].event_uid).toBe("ev-4");
  });

  test("returns the same state for a duplicate id", () => {
    const view = state([event(1)]);
    expect(applyEvent(view, event(1))).toBe(view);
  });

  test("never removes an agent because an event mentions another actor", () => {
    const view = state();
    const next = applyEvent(
      view,
      event(9, { agent_id: "ag-deleted", type: "agent_deleted", payload: { reason: "cancelled" } }),
    );
    expect(next.agents).toBe(view.agents);
    expect(next.agents.map((item) => item.id)).toEqual(["ag-root"]);
    expect(next.events.map((item) => item.id)).toEqual([9]);
  });

  test("mergeEvents unions a snapshot with already streamed events", () => {
    const merged = mergeEvents([event(2), event(4)], [event(1), event(2), event(3)]);
    expect(merged.map((item) => item.id)).toEqual([1, 2, 3, 4]);
  });
});
