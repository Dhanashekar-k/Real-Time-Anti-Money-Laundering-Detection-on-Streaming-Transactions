import { formatUsd, formatUtc } from "../lib";
import type { CaseDetail } from "../types";

/** Baseline left pane: the alert metadata and nothing else. */
export function MetaPane({ detail }: { detail: CaseDetail }) {
  return (
    <div className="card">
      <h2>Alert</h2>
      <dl className="kv">
        <dt>Subject</dt>
        <dd className="mono">{detail.subject}</dd>
        <dt>Bank</dt>
        <dd>{detail.bank_id}</dd>
        <dt>Case day</dt>
        <dd>{detail.case_day}</dd>
        <dt>Max score</dt>
        <dd>{detail.max_score.toFixed(3)}</dd>
      </dl>
      {detail.alerts.map((a) => (
        <dl className="kv alert" key={a.tx_id}>
          <dt>Transaction</dt>
          <dd className="mono">{a.tx_id}</dd>
          <dt>Time (UTC)</dt>
          <dd>{formatUtc(a.event_ts_ms)}</dd>
          <dt>From → to</dt>
          <dd className="mono">
            {a.sender} → {a.receiver}
          </dd>
          <dt>Amount</dt>
          <dd>{formatUsd(a.amount_usd_cents)}</dd>
          <dt>Score</dt>
          <dd>{a.score.toFixed(3)}</dd>
          <dt>Threshold</dt>
          <dd>
            {a.threshold.toFixed(3)} <span className="muted">({a.threshold_version})</span>
          </dd>
          <dt>Model</dt>
          <dd>{a.model_version}</dd>
        </dl>
      ))}
    </div>
  );
}
