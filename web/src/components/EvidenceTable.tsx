import { useEffect, useMemo, useRef, useState } from "react";
import { chipId, formatUsd, formatUtc, sortEdges, type EdgeSortKey, type SortDir } from "../lib";
import type { EvidenceOut } from "../types";

interface Props {
  evidence: EvidenceOut;
  selectedTx: number | null;
  onSelect: (txId: number | null) => void;
}

const COLUMNS: { key: EdgeSortKey; label: string; num?: boolean }[] = [
  { key: "tx_id", label: "tx_id", num: true },
  { key: "event_ts_ms", label: "Time (UTC)" },
  { key: "sender", label: "Sender" },
  { key: "receiver", label: "Receiver" },
  { key: "amount_usd_cents", label: "Amount USD", num: true },
  { key: "payment_currency", label: "Currency" },
  { key: "payment_format", label: "Format" },
  { key: "alerted", label: "Alerted" },
];

export function EvidenceTable({ evidence, selectedTx, onSelect }: Props) {
  const [key, setKey] = useState<EdgeSortKey>("event_ts_ms");
  const [dir, setDir] = useState<SortDir>("asc");
  const rows = useMemo(() => sortEdges(evidence.edges, key, dir), [evidence.edges, key, dir]);
  const wrap = useRef<HTMLDivElement>(null);

  useEffect(() => {
    if (selectedTx === null) return;
    wrap.current
      ?.querySelector(`[data-row="${chipId(selectedTx)}"]`)
      ?.scrollIntoView({ block: "nearest" });
  }, [selectedTx]);

  const header = (c: (typeof COLUMNS)[number]) => {
    const active = c.key === key;
    return (
      <th
        key={c.key}
        className={`sortable ${c.num ? "num" : ""}`}
        aria-sort={active ? (dir === "asc" ? "ascending" : "descending") : "none"}
      >
        <button
          type="button"
          onClick={() => {
            if (active) setDir(dir === "asc" ? "desc" : "asc");
            else (setKey(c.key), setDir("asc"));
          }}
        >
          {c.label} {active ? (dir === "asc" ? "▲" : "▼") : ""}
        </button>
      </th>
    );
  };

  return (
    <div className="evidence">
      <div className="row">
        <h2>Evidence</h2>
        <span className="muted">
          {evidence.edges.length} transactions
          {evidence.truncated && (
            <>
              {" "}
              · <strong>truncated</strong>: showing {evidence.edges.length} of{" "}
              {evidence.total_edges ?? "an unknown number of"} edges
            </>
          )}
        </span>
      </div>
      <div className="scroll" ref={wrap}>
        <table className="data">
          <thead>
            <tr>{COLUMNS.map(header)}</tr>
          </thead>
          <tbody>
            {rows.map((e) => (
              <tr
                key={e.tx_id}
                data-row={chipId(e.tx_id)}
                className={selectedTx === e.tx_id ? "selected" : ""}
                onClick={() => onSelect(selectedTx === e.tx_id ? null : e.tx_id)}
              >
                <td className="num mono">{e.tx_id}</td>
                <td className="mono">{formatUtc(e.event_ts_ms)}</td>
                <td className="mono">{e.sender}</td>
                <td className="mono">{e.receiver}</td>
                <td className="num">{formatUsd(e.amount_usd_cents)}</td>
                <td>
                  {e.payment_currency}
                  {e.receiving_currency !== e.payment_currency ? ` → ${e.receiving_currency}` : ""}
                </td>
                <td>{e.payment_format}</td>
                <td>{e.alerted ? <span className="tag alerted">alerted</span> : ""}</td>
              </tr>
            ))}
          </tbody>
        </table>
      </div>
    </div>
  );
}
