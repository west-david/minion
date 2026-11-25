import { useMemo } from "react";
import type { Agent } from "./api";
import { shortId } from "./api";

const COL_W = 200;
const ROW_H = 72;
const NODE_W = 168;
const NODE_H = 46;
const PAD = 22;

export type LineageTone = "ok" | "wait" | "fail" | "idle";

export type LineageNode = {
  id: string;
  x: number;
  y: number;
  w: number;
  h: number;
  agent: Agent;
};

export type LineageEdge = {
  from: string;
  to: string;
  kind: "parent" | "review";
};

export type LineageLayout = {
  nodes: LineageNode[];
  edges: LineageEdge[];
  width: number;
  height: number;
};

function rank(agent: Agent): number {
  const created = Date.parse(agent.created_at);
  return Number.isNaN(created) ? 0 : created;
}

// layoutLineage places one column per agent depth and one row per agent,
// ordered by creation time inside its column. A reviewer hangs off the coder
// it reviewed (`review_of`) instead of its coordinator parent, so the review
// edge always runs coder -> reviewer.
export function layoutLineage(agents: Agent[]): LineageLayout {
  const columns = new Map<number, Agent[]>();
  for (const agent of agents) {
    const depth = Math.max(0, agent.depth);
    const column = columns.get(depth);
    if (column) column.push(agent);
    else columns.set(depth, [agent]);
  }

  const nodes: LineageNode[] = [];
  const ordered = [...columns.keys()].sort((a, b) => a - b);
  let rows = 0;
  for (const depth of ordered) {
    const column = columns.get(depth) ?? [];
    column.sort((a, b) => rank(a) - rank(b) || a.id.localeCompare(b.id));
    rows = Math.max(rows, column.length);
    column.forEach((agent, row) => {
      nodes.push({
        id: agent.id,
        x: PAD + depth * COL_W,
        y: PAD + row * ROW_H,
        w: NODE_W,
        h: NODE_H,
        agent,
      });
    });
  }

  const present = new Set(agents.map((agent) => agent.id));
  const edges: LineageEdge[] = [];
  for (const agent of agents) {
    if (agent.review_of !== null && present.has(agent.review_of)) {
      edges.push({ from: agent.review_of, to: agent.id, kind: "review" });
      continue;
    }
    if (agent.parent_agent_id !== null && present.has(agent.parent_agent_id)) {
      edges.push({ from: agent.parent_agent_id, to: agent.id, kind: "parent" });
    }
  }

  const maxDepth = ordered.length === 0 ? 0 : ordered[ordered.length - 1];
  return {
    nodes,
    edges,
    width: PAD * 2 + NODE_W + maxDepth * COL_W,
    height: PAD * 2 + Math.max(rows - 1, 0) * ROW_H + NODE_H,
  };
}

export function agentTone(agent: Agent): LineageTone {
  if (agent.phase === "crashed" || agent.activity === "limits_exceeded") return "fail";
  if (agent.phase === "deleted") return "idle";
  if (agent.activity === "completed") return "ok";
  if (agent.activity === "executing" || agent.activity === "thinking") return "ok";
  if (
    agent.activity === "blocked" ||
    agent.activity === "waiting_for_input" ||
    agent.phase === "pending" ||
    agent.phase === "resuming" ||
    agent.phase === "suspending" ||
    agent.phase === "suspended"
  ) {
    return "wait";
  }
  return "idle";
}

type Props = {
  agents: Agent[];
  selectedId: string | null;
  onSelect: (agentId: string) => void;
};

// nodeStatus is the second line of a node: what the agent is doing right now,
// or why it is not doing anything.
export function nodeStatus(agent: Agent): string {
  if (agent.waiting_for) return `queued: ${agent.waiting_for}`;
  if (agent.phase === "crashed") return "crashed";
  if (agent.phase === "deleted") return "deleted";
  if (agent.activity === "executing" || agent.activity === "thinking") return agent.activity;
  if (agent.activity === "waiting_for_input") return "waiting for input";
  if (agent.activity === "blocked") return "blocked";
  if (agent.activity === "limits_exceeded") return "limits exceeded";
  if (agent.activity === "completed") return "completed";
  return `${agent.phase} · ${agent.activity}`;
}

export default function Lineage({ agents, selectedId, onSelect }: Props) {
  const layout = useMemo(() => layoutLineage(agents), [agents]);
  const positions = useMemo(() => new Map(layout.nodes.map((node) => [node.id, node])), [layout]);

  return (
    <svg
      className="lineage"
      width={Math.max(layout.width, 1)}
      height={Math.max(layout.height, 1)}
      viewBox={`0 0 ${Math.max(layout.width, 1)} ${Math.max(layout.height, 1)}`}
      role="group"
      aria-label="agent genealogy"
    >
      {layout.edges.map((edge) => {
        const from = positions.get(edge.from);
        const to = positions.get(edge.to);
        if (!from || !to) return null;
        const x1 = from.x + from.w;
        const y1 = from.y + from.h / 2;
        const x2 = to.x;
        const y2 = to.y + to.h / 2;
        const mid = (x1 + x2) / 2;
        return (
          <path
            key={`${edge.from}-${edge.to}`}
            className={edge.kind === "review" ? "edge edge-review" : "edge"}
            d={`M ${x1} ${y1} C ${mid} ${y1} ${mid} ${y2} ${x2} ${y2}`}
          />
        );
      })}
      {layout.nodes.map((node) => {
        const selected = node.id === selectedId;
        return (
          <g
            key={node.id}
            className={`node tone-${agentTone(node.agent)}${selected ? " selected" : ""}`}
            role="button"
            tabIndex={0}
            aria-label={`${node.agent.role} ${shortId(node.id)} ${node.agent.phase}`}
            aria-pressed={selected}
            onClick={() => onSelect(node.id)}
            onKeyDown={(event) => {
              if (event.key === "Enter" || event.key === " ") {
                event.preventDefault();
                onSelect(node.id);
              }
            }}
          >
            <title>{node.agent.objective}</title>
            <rect x={node.x} y={node.y} width={node.w} height={node.h} />
            <text x={node.x + 8} y={node.y + 18}>
              {node.agent.role} · {shortId(node.id)}
            </text>
            <text className="node-status" x={node.x + 8} y={node.y + 34}>
              {nodeStatus(node.agent)}
            </text>
          </g>
        );
      })}
    </svg>
  );
}
