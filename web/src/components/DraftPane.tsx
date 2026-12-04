import { chipId } from "../lib";
import type { DraftOut } from "../types";

interface Props {
  draft: DraftOut;
  selectedTx: number | null;
  onSelect: (txId: number | null) => void;
}

export function DraftPane({ draft, selectedTx, onSelect }: Props) {
  const pass = draft.validator_status === "pass";
  return (
    <div className="card draft">
      <div className="row">
        <h2>Draft</h2>
        <span className={`badge ${pass ? "pass" : "review"}`}>
          {pass ? "validator: pass" : "needs review"}
        </span>
      </div>

      <div className="suggestion">
        <div className="label">Suggested pattern (low confidence)</div>
        <div className="mono">{draft.pattern_type}</div>
        <p className="muted small">
          This label is unreliable. It is a suggestion to check against the evidence, not a verdict.
        </p>
      </div>

      <h3>Summary</h3>
      <p>{draft.summary}</p>

      <h3>Pattern rationale</h3>
      <p>{draft.pattern_rationale}</p>

      <h3>Findings</h3>
      {draft.findings.length === 0 && <p className="muted">None.</p>}
      <ul className="findings">
        {draft.findings.map((f, i) => (
          <li key={i}>
            <p>{f.statement}</p>
            <div className="chips">
              {f.tx_ids.map((t) => (
                <button
                  type="button"
                  key={t}
                  className={`chip ${selectedTx === t ? "on" : ""}`}
                  data-chip={chipId(t)}
                  onClick={() => onSelect(selectedTx === t ? null : t)}
                  title="Highlight in the graph and the table"
                >
                  tx {t}
                </button>
              ))}
              {f.accounts.map((a) => (
                <span key={a} className="acct mono">
                  {a}
                </span>
              ))}
            </div>
          </li>
        ))}
      </ul>

      <h3>
        Evidence limitations <span className="unchecked">not checked by the validator</span>
      </h3>
      <p>{draft.evidence_limitations || <span className="muted">None stated.</span>}</p>

      <h3>
        Open questions <span className="unchecked">not checked by the validator</span>
      </h3>
      {draft.open_questions.length === 0 ? (
        <p className="muted">None.</p>
      ) : (
        <ul>
          {draft.open_questions.map((q, i) => (
            <li key={i}>{q}</li>
          ))}
        </ul>
      )}
    </div>
  );
}
