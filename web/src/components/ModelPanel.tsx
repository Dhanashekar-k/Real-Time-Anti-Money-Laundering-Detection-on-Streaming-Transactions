import { contribBar, topContribs } from "../lib";
import type { AlertOut } from "../types";

export function ModelPanel({ alert, assisted }: { alert: AlertOut | null; assisted: boolean }) {
  if (!alert) {
    return (
      <div className="card">
        <h2>Model</h2>
        <p className="muted">No alerts on this case.</p>
      </div>
    );
  }
  const contribs = assisted ? topContribs(alert.top_contribs, 5) : [];
  return (
    <div className="card">
      <h2>Model</h2>
      <dl className="kv">
        <dt>Score</dt>
        <dd>{alert.score.toFixed(3)}</dd>
        <dt>Threshold</dt>
        <dd>{alert.threshold.toFixed(3)}</dd>
        <dt>Model version</dt>
        <dd>{alert.model_version}</dd>
      </dl>
      {assisted && contribs.length > 0 && (
        <>
          <h3>Top features (highest-score alert)</h3>
          <ul className="contribs">
            {contribs.map((c) => (
              <li key={c.feature}>
                <div className="cname mono" title={c.feature}>
                  {c.feature}
                </div>
                <div className="cval">{Number.isInteger(c.value) ? c.value : c.value.toFixed(3)}</div>
                <div className="bar" aria-label={c.contribution >= 0 ? "raises the score" : "lowers the score"}>
                  <span
                    className={c.contribution >= 0 ? "pos" : "neg"}
                    style={{ width: `${Math.round(contribBar(c, contribs) * 100)}%` }}
                  />
                </div>
                <div className="csign">
                  {c.contribution >= 0 ? "+" : "−"}
                  {Math.abs(c.contribution).toFixed(3)}
                </div>
              </li>
            ))}
          </ul>
        </>
      )}
    </div>
  );
}
