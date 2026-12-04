// Pure helpers: no DOM, no network. Unit-tested in lib.test.ts.
import type {
  AlertOut,
  CaseDetail,
  CaseRow,
  Contribution,
  Decision,
  DecisionIn,
  EdgeOut,
  Mode,
} from "./types";

/** Edge width in px, proportional to log10 of the USD amount, clamped to [1, 10]. */
export function edgeWidth(amountUsdCents: number): number {
  const usd = Math.max(amountUsdCents, 0) / 100;
  const w = 1.5 * Math.log10(usd + 1);
  return Math.min(10, Math.max(1, w));
}

export type EdgeSortKey =
  | "tx_id"
  | "event_ts_ms"
  | "sender"
  | "receiver"
  | "amount_usd_cents"
  | "payment_currency"
  | "payment_format"
  | "alerted";
export type SortDir = "asc" | "desc";

/** Returns a new array; ties are broken by tx_id so the order is stable and total. */
export function sortEdges(edges: readonly EdgeOut[], key: EdgeSortKey, dir: SortDir): EdgeOut[] {
  const sign = dir === "asc" ? 1 : -1;
  const val = (e: EdgeOut): number | string => {
    const v = e[key];
    return typeof v === "boolean" ? (v ? 1 : 0) : v;
  };
  return [...edges].sort((a, b) => {
    const x = val(a);
    const y = val(b);
    const c = x < y ? -1 : x > y ? 1 : 0;
    return c !== 0 ? sign * c : a.tx_id - b.tx_id;
  });
}

/** The reason codes the server offers for a decision (empty until it has answered). */
export function reasonCodesFor(
  codes: Record<string, string[]> | undefined,
  decision: Decision | "",
): string[] {
  if (!codes || decision === "") return [];
  return codes[decision] ?? [];
}

/** The alert with the highest score (first one on ties), or null. */
export function topAlert(alerts: readonly AlertOut[]): AlertOut | null {
  let best: AlertOut | null = null;
  for (const a of alerts) if (best === null || a.score > best.score) best = a;
  return best;
}

/** The n largest contributions by absolute value. */
export function topContribs(contribs: readonly Contribution[] | null, n = 5): Contribution[] {
  if (!contribs) return [];
  return [...contribs]
    .sort((a, b) => Math.abs(b.contribution) - Math.abs(a.contribution))
    .slice(0, n);
}

/** Bar length in [0, 1] for a contribution, relative to the largest one shown. */
export function contribBar(c: Contribution, all: readonly Contribution[]): number {
  const max = Math.max(...all.map((x) => Math.abs(x.contribution)), 0);
  return max === 0 ? 0 : Math.abs(c.contribution) / max;
}

/** The body of a decision. `edited_narrative` is sent only when the text was changed. */
export function buildDecision(
  decision: Decision,
  reasonCode: string,
  uiMode: Mode,
  original: string | null,
  current: string,
): DecisionIn {
  const body: DecisionIn = { decision, reason_code: reasonCode, ui_mode: uiMode };
  if (original !== null && current !== original) body.edited_narrative = current;
  return body;
}

/** First case that is not decided, searching forward from the one after `afterId` and wrapping. */
export function nextOpenCase(rows: readonly CaseRow[], afterId?: number): CaseRow | null {
  const open = (r: CaseRow) => r.status !== "decided";
  const i = afterId === undefined ? -1 : rows.findIndex((r) => r.case_id === afterId);
  const ordered = i < 0 ? rows : [...rows.slice(i + 1), ...rows.slice(0, i)];
  return ordered.find(open) ?? null;
}

/** A tx chip is addressed as "tx:<id>" (graph edge id, table row key, chip key). */
export function chipId(txId: number): string {
  return `tx:${txId}`;
}

export function parseChipId(id: string): number | null {
  const m = /^tx:(\d+)$/.exec(id);
  return m && m[1] !== undefined ? Number(m[1]) : null;
}

/** Cases of the study carry a non-null mode on every row. */
export function isStudyList(rows: readonly CaseRow[]): boolean {
  return rows.length > 0 && rows.every((r) => r.mode !== null);
}

export function formatUsd(cents: number): string {
  return (cents / 100).toLocaleString("en-US", {
    style: "currency",
    currency: "USD",
    maximumFractionDigits: 2,
  });
}

export function formatUtc(ms: number): string {
  return new Date(ms).toISOString().replace("T", " ").slice(0, 19);
}

export function formatIso(iso: string): string {
  return new Date(iso).toISOString().replace("T", " ").slice(0, 19);
}

/** Age as "3d 4h", "5h 12m" or "7m". */
export function formatAge(createdIso: string, nowMs: number): string {
  const mins = Math.max(0, Math.floor((nowMs - new Date(createdIso).getTime()) / 60000));
  if (mins < 60) return `${mins}m`;
  const hours = Math.floor(mins / 60);
  if (hours < 48) return `${hours}h ${mins % 60}m`;
  return `${Math.floor(hours / 24)}d ${hours % 24}h`;
}

/** What the case page shows depends only on the server's answer. */
export function view(detail: CaseDetail) {
  return {
    assisted: detail.ui_mode === "assisted",
    graph: detail.ui_mode === "assisted" && detail.evidence?.nodes != null,
    draft: detail.draft,
  };
}
