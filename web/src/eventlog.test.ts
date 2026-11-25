import { describe, expect, test } from "bun:test";
import type { Event } from "./api";
import { summarize } from "./EventLog";

function event(type: string, body: Record<string, unknown>): Event {
  return {
    id: 1,
    event_uid: "ev-1",
    intent_id: "in-1",
    agent_id: "ag-1",
    type,
    source_quality: "attested",
    payload: body,
    created_at: "2026-11-25T02:00:00Z",
  } as Event;
}

describe("event summaries", () => {
  test("a published result names the PR and head", () => {
    const text = summarize(
      event("result_published", { pr_url: "fixture://minion/fixture/repo/pull/3", head_sha: "9fb127c25222f8e8" }),
    );
    expect(text).toContain("fixture://minion/fixture/repo/pull/3");
    expect(text).toContain("9fb127c2");
  });

  test("a queued agent carries its reason", () => {
    expect(summarize(event("agent_queued", { reason: "no_worker_capacity" }))).toBe(
      "queued: no_worker_capacity",
    );
  });

  test("a policy denial carries the tool and code", () => {
    expect(
      summarize(event("policy_decided", { tool: "spawn_agent", decision: "denied", code: "duplicate_spawn" })),
    ).toContain("spawn_agent denied: duplicate_spawn");
  });

  test("an open decision carries the question", () => {
    expect(summarize(event("intervention_opened", { question: "Which branch?" }))).toBe(
      "decision needed: Which branch?",
    );
  });

  test("an unknown type falls back to its payload rather than nothing", () => {
    expect(summarize(event("something_new", { detail: "value" }))).toContain("value");
  });

  test("a string payload parses as JSON", () => {
    expect(summarize(event("agent_activity", JSON.stringify({ activity: "executing" }) as unknown as Record<string, unknown>))).toBe(
      "activity: executing",
    );
  });
});
