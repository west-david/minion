import { useState } from "react";
import type { Agent, Artifact, Result } from "./api";
import { shortId } from "./api";
import { agentTone } from "./Lineage";

type Props = {
  agent: Agent | null;
  artifacts: Artifact[];
  results: Result[];
  onSuspend: (agentId: string) => void;
  onResume: (agentId: string) => void;
  onMessage: (agentId: string, message: string) => Promise<void>;
};

// ago renders an age so "working" and "starved" are told apart at a glance.
function ago(iso?: string): string {
  if (!iso) return "nothing yet";
  const seconds = Math.max(0, Math.round((Date.now() - Date.parse(iso)) / 1000));
  if (seconds < 90) return `${seconds}s ago`;
  if (seconds < 5400) return `${Math.round(seconds / 60)}m ago`;
  return `${Math.round(seconds / 3600)}h ago`;
}

// describeState says what an agent is actually doing, not just its phase.
function describeState(agent: Agent): string {
  if (agent.phase === "crashed") return "crashed";
  if (agent.phase === "suspended") return "stopped (suspended)";
  if (agent.activity === "executing" || agent.activity === "thinking") return "working";
  if (agent.activity === "completed") return "finished its work";
  if (agent.activity === "idle") return "between turns";
  return agent.activity;
}

export default function EvidencePane({ agent, artifacts, results, onSuspend, onResume, onMessage }: Props) {
  const [draft, setDraft] = useState("");
  const [sending, setSending] = useState(false);

  if (!agent) {
    return (
      <aside className="evidence">
        <p className="empty">select an agent to inspect its evidence</p>
      </aside>
    );
  }

  const tone = agentTone(agent);
  const canSuspend = agent.phase !== "suspended" && agent.phase !== "deleted" && agent.phase !== "crashed";
  const canResume = agent.phase === "suspended" || agent.phase === "crashed";

  const submitMessage = async (): Promise<void> => {
    const text = draft.trim();
    if (text === "" || sending) return;
    setSending(true);
    try {
      await onMessage(agent.id, text);
      setDraft("");
    } catch {
      // The controller error is already surfaced by App.
    } finally {
      setSending(false);
    }
  };

  return (
    <aside className="evidence">
      <h2>
        {agent.role} · {shortId(agent.id)}
      </h2>
      <dl className="fields">
        <dt>phase</dt>
        <dd className={`tone-text tone-${tone}`}>{agent.phase}</dd>
        <dt>activity</dt>
        <dd className={`tone-text tone-${tone}`}>{agent.activity}</dd>
        <dt>state</dt>
        <dd className={`tone-text tone-${tone}`}>
          {agent.waiting_for ? `queued: ${agent.waiting_for}` : describeState(agent)}
        </dd>
        <dt>last event</dt>
        <dd>{ago(agent.last_event_at)}</dd>
        <dt>heartbeat</dt>
        <dd>{ago(agent.last_heartbeat_at)}</dd>
        <dt>depth</dt>
        <dd>{agent.depth}</dd>
        <dt>session</dt>
        <dd>{agent.omp_session_id === "" ? "no omp session" : agent.omp_session_id}</dd>
        <dt>actor</dt>
        <dd>{agent.actor_uid === "" ? "not scheduled" : agent.actor_uid}</dd>
        <dt>branch</dt>
        <dd>{agent.branch === "" ? "unassigned" : agent.branch}</dd>
        <dt>head</dt>
        <dd>{agent.head_sha === "" ? "no commit" : agent.head_sha.slice(0, 12)}</dd>
        <dt>cost</dt>
        <dd>${agent.cost_usd.toFixed(2)}</dd>
        <dt>ci repairs</dt>
        <dd>{agent.ci_repairs}</dd>
        <dt>review round</dt>
        <dd>{agent.review_round}</dd>
        <dt>review of</dt>
        <dd>{agent.review_of === null ? "none" : shortId(agent.review_of)}</dd>
        <dt>pr</dt>
        <dd>
          {agent.pr_url === "" ? (
            "no draft pr"
          ) : (
            <a href={agent.pr_url} target="_blank" rel="noreferrer">
              {agent.pr_url}
            </a>
          )}
        </dd>
      </dl>

      <div className="actions">
        <button type="button" onClick={() => onSuspend(agent.id)} disabled={!canSuspend}>
          suspend
        </button>
        <button type="button" onClick={() => onResume(agent.id)} disabled={!canResume}>
          resume
        </button>
      </div>

      <div className="message">
        <textarea
          rows={3}
          value={draft}
          onChange={(event) => setDraft(event.target.value)}
          placeholder="message this agent"
          aria-label="message this agent"
        />
        <button type="button" onClick={() => void submitMessage()} disabled={sending || draft.trim() === ""}>
          {sending ? "sending" : "send"}
        </button>
      </div>

      <h3>artifacts · {artifacts.length}</h3>
      {artifacts.length === 0 ? (
        <p className="empty">this agent has published no artifacts</p>
      ) : (
        <ul className="items">
          {artifacts.map((artifact) => (
            <li key={artifact.id}>
              <span>{artifact.kind}</span> {artifact.name}
              <span className="meta">
                {" "}
                {artifact.size} bytes · {artifact.sha256.slice(0, 12)}
              </span>
            </li>
          ))}
        </ul>
      )}

      <h3>results · {results.length}</h3>
      {results.length === 0 ? (
        <p className="empty">this agent has published no result</p>
      ) : (
        <ul className="items">
          {results.map((result) => (
            <li key={result.id}>
              <strong>{result.title}</strong>
              <p>{result.summary}</p>
              <span className="meta">head {result.head_sha.slice(0, 12)}</span>
            </li>
          ))}
        </ul>
      )}
    </aside>
  );
}
