import { useState } from "react";
import type { Intervention } from "./api";
import { shortId } from "./api";

type Props = {
  interventions: Intervention[];
  onResolve: (interventionId: string, answer: string) => Promise<void>;
};

// The inbox is a strip above the stage, not an overlay: an open decision must
// not cover the lineage it is about. It stays collapsed to one line until the
// operator asks for the answer box.
export default function InterventionInbox({ interventions, onResolve }: Props) {
  const [answers, setAnswers] = useState<Record<string, string>>({});
  const [busy, setBusy] = useState(false);
  const [expanded, setExpanded] = useState(false);
  const open = interventions.filter((intervention) => intervention.status === "open");

  if (open.length === 0) return null;

  const resolve = async (interventionId: string): Promise<void> => {
    const answer = (answers[interventionId] ?? "").trim();
    if (answer === "" || busy) return;
    setBusy(true);
    try {
      await onResolve(interventionId, answer);
      setAnswers((previous) => ({ ...previous, [interventionId]: "" }));
    } catch {
      // The controller error is already surfaced by App.
    } finally {
      setBusy(false);
    }
  };

  return (
    <section className={`inbox${expanded ? " inbox-open" : ""}`} aria-label="open interventions">
      <button type="button" className="inbox-bar" aria-expanded={expanded} onClick={() => setExpanded(!expanded)}>
        <span className="inbox-title">human decision required · {open.length}</span>
        <span className="inbox-subject">{open[0].question}</span>
        <span className="inbox-toggle">{expanded ? "hide" : "answer"}</span>
      </button>
      {expanded
        ? open.map((intervention) => (
            <article key={intervention.id}>
              <p className="inbox-question">{intervention.question}</p>
              {intervention.context === "" ? null : <pre className="inbox-context">{intervention.context}</pre>}
              <p className="inbox-meta">
                agent {shortId(intervention.agent_id)} · {intervention.created_at.slice(0, 19).replace("T", " ")}
              </p>
              <textarea
                rows={2}
                value={answers[intervention.id] ?? ""}
                onChange={(event) => setAnswers((previous) => ({ ...previous, [intervention.id]: event.target.value }))}
                placeholder="answer for the controller"
                aria-label={`answer intervention ${intervention.id}`}
              />
              <button
                type="button"
                onClick={() => void resolve(intervention.id)}
                disabled={busy || (answers[intervention.id] ?? "").trim() === ""}
              >
                resolve
              </button>
            </article>
          ))
        : null}
    </section>
  );
}
