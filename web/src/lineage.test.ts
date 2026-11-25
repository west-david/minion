import { describe, expect, test } from "bun:test";
import type { Agent } from "./api";
import { layoutLineage } from "./Lineage";

function agent(overrides: Partial<Agent> & { id: string; depth: number }): Agent {
  return {
    intent_id: "in-1",
    parent_agent_id: null,
    review_of: null,
    role: "coder",
    template: "coder",
    phase: "running",
    activity: "executing",
    actor_uid: "",
    omp_session_id: "",
    branch: "",
    pr_url: "",
    head_sha: "",
    cost_usd: 0,
    ci_repairs: 0,
    review_round: 0,
    objective: "add greet",
    created_at: "2026-11-24T10:00:00Z",
    updated_at: "2026-11-24T10:00:00Z",
    ...overrides,
  };
}

const root = agent({ id: "ag-root", depth: 0, role: "coordinator", created_at: "2026-11-24T10:00:00Z" });
const coder = agent({
  id: "ag-coder",
  depth: 1,
  parent_agent_id: "ag-root",
  created_at: "2026-11-24T10:01:00Z",
});
const distiller = agent({
  id: "ag-distiller",
  depth: 1,
  role: "distiller",
  parent_agent_id: "ag-root",
  created_at: "2026-11-24T10:03:00Z",
});
const reviewer = agent({
  id: "ag-reviewer",
  depth: 2,
  role: "reviewer",
  parent_agent_id: "ag-root",
  review_of: "ag-coder",
  created_at: "2026-11-24T10:02:00Z",
});

describe("layoutLineage", () => {
  test("places one column per depth and orders rows by creation time", () => {
    const layout = layoutLineage([distiller, reviewer, coder, root]);
    const byId = new Map(layout.nodes.map((node) => [node.id, node]));

    expect(layout.nodes).toHaveLength(4);
    expect(byId.get("ag-root")?.x).toBeLessThan(byId.get("ag-coder")?.x ?? 0);
    expect(byId.get("ag-coder")?.x).toBe(byId.get("ag-distiller")?.x);
    expect(byId.get("ag-coder")?.y).toBeLessThan(byId.get("ag-distiller")?.y ?? 0);
    expect(byId.get("ag-reviewer")?.x).toBeGreaterThan(byId.get("ag-coder")?.x ?? 0);
    expect(layout.width).toBeGreaterThan(0);
    expect(layout.height).toBeGreaterThan(0);
  });

  test("attaches a reviewer to the coder it reviewed", () => {
    const layout = layoutLineage([root, coder, reviewer]);
    expect(layout.edges).toContainEqual({ from: "ag-coder", to: "ag-reviewer", kind: "review" });
    expect(layout.edges).toContainEqual({ from: "ag-root", to: "ag-coder", kind: "parent" });
    expect(layout.edges).not.toContainEqual({ from: "ag-root", to: "ag-reviewer", kind: "parent" });
  });

  test("drops edges whose other endpoint is not in the tree", () => {
    const orphan = agent({ id: "ag-orphan", depth: 1, parent_agent_id: "ag-missing" });
    const layout = layoutLineage([orphan]);
    expect(layout.nodes).toHaveLength(1);
    expect(layout.edges).toEqual([]);
  });

  test("lays out an empty tree without collapsing to nothing", () => {
    const layout = layoutLineage([]);
    expect(layout.nodes).toEqual([]);
    expect(layout.edges).toEqual([]);
    expect(layout.width).toBeGreaterThan(0);
    expect(layout.height).toBeGreaterThan(0);
  });
});
