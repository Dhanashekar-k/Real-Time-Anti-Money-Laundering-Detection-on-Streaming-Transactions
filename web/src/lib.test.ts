import { describe, expect, it } from "vitest";
import {
  buildDecision,
  chipId,
  contribBar,
  edgeWidth,
  formatAge,
  nextOpenCase,
  parseChipId,
  reasonCodesFor,
  sortEdges,
  topAlert,
  topContribs,
} from "./lib";
import type { AlertOut, CaseRow, Contribution, EdgeOut } from "./types";

const edge = (tx: number, over: Partial<EdgeOut> = {}): EdgeOut => ({
  tx_id: tx,
  event_ts_ms: 1000 * tx,
  sender: "ACCT-1",
  receiver: "ACCT-2",
  amount_usd_cents: 100,
  payment_currency: "USD",
  receiving_currency: "USD",
  payment_format: "ACH",
  alerted: false,
  ...over,
});

const row = (id: number, status: string): CaseRow => ({
  case_id: id,
  bank_id: "A",
  subject: "ACCT-1",
  case_day: "2022-09-09",
  status,
  max_score: 0.9,
  n_alerts: 1,
  created_at: "2022-09-09T00:00:00Z",
  mode: null,
  position: null,
  practice: null,
});

describe("edgeWidth", () => {
  it("grows with log of the amount and is clamped to [1, 10]", () => {
    expect(edgeWidth(0)).toBe(1);
    expect(edgeWidth(100)).toBe(1); // $1
    const a = edgeWidth(100_00); // $100
    const b = edgeWidth(100_000_00); // $100,000
    expect(a).toBeGreaterThan(1);
    expect(b).toBeGreaterThan(a);
    expect(b / a).toBeLessThan(2.6); // log, not linear (1000x the amount)
    expect(edgeWidth(Number.MAX_SAFE_INTEGER)).toBe(10);
  });
});

describe("sortEdges", () => {
  const edges = [
    edge(3, { amount_usd_cents: 500, alerted: true, sender: "B" }),
    edge(1, { amount_usd_cents: 900, sender: "A" }),
    edge(2, { amount_usd_cents: 500, sender: "C" }),
  ];
  it("sorts numbers, strings and booleans in both directions without mutating", () => {
    expect(sortEdges(edges, "amount_usd_cents", "desc").map((e) => e.tx_id)).toEqual([1, 2, 3]);
    expect(sortEdges(edges, "sender", "desc").map((e) => e.tx_id)).toEqual([2, 3, 1]);
    expect(sortEdges(edges, "alerted", "desc").map((e) => e.tx_id)).toEqual([3, 1, 2]);
    expect(edges.map((e) => e.tx_id)).toEqual([3, 1, 2]);
  });
  it("breaks ties by tx_id, ascending, in either direction", () => {
    expect(sortEdges(edges, "amount_usd_cents", "asc").map((e) => e.tx_id)).toEqual([2, 3, 1]);
    expect(sortEdges(edges, "amount_usd_cents", "desc").slice(1).map((e) => e.tx_id)).toEqual([2, 3]);
  });
});

describe("reason codes", () => {
  const codes = { escalate: ["structuring"], dismiss: ["other_benign", "internal_transfer"] };
  it("lists what the server sent for the chosen decision", () => {
    expect(reasonCodesFor(codes, "dismiss")).toEqual(["other_benign", "internal_transfer"]);
    expect(reasonCodesFor(codes, "")).toEqual([]);
    expect(reasonCodesFor(undefined, "escalate")).toEqual([]);
  });
});

describe("contributions", () => {
  const cs: Contribution[] = [
    { feature: "a", value: 1, contribution: 0.1 },
    { feature: "b", value: 2, contribution: -0.5 },
    { feature: "c", value: 3, contribution: 0.3 },
  ];
  it("takes the n largest by absolute value and scales the bars", () => {
    const top = topContribs(cs, 2);
    expect(top.map((c) => c.feature)).toEqual(["b", "c"]);
    expect(contribBar(top[0]!, top)).toBe(1);
    expect(contribBar(top[1]!, top)).toBeCloseTo(0.6);
    expect(topContribs(null)).toEqual([]);
  });
  it("picks the highest-score alert", () => {
    const al = (tx: number, score: number) => ({ tx_id: tx, score }) as AlertOut;
    expect(topAlert([al(1, 0.6), al(2, 0.9), al(3, 0.9)])?.tx_id).toBe(2);
    expect(topAlert([])).toBeNull();
  });
});

describe("buildDecision", () => {
  it("omits edited_narrative unless the text differs", () => {
    const same = buildDecision("dismiss", "other_benign", "assisted", "text", "text");
    expect("edited_narrative" in same).toBe(false);
    const changed = buildDecision("escalate", "structuring", "assisted", "text", "text 2");
    expect(changed.edited_narrative).toBe("text 2");
    const baseline = buildDecision("dismiss", "other_benign", "baseline", null, "");
    expect(baseline).toEqual({ decision: "dismiss", reason_code: "other_benign", ui_mode: "baseline" });
  });
});

describe("nextOpenCase", () => {
  const rows = [row(1, "decided"), row(2, "ready"), row(3, "decided"), row(4, "ready")];
  it("opens the first non-decided case, or the next one after the current", () => {
    expect(nextOpenCase(rows)?.case_id).toBe(2);
    expect(nextOpenCase(rows, 2)?.case_id).toBe(4);
    expect(nextOpenCase(rows, 4)?.case_id).toBe(2); // wraps
    expect(nextOpenCase([row(1, "decided")])).toBeNull();
  });
});

describe("chip ids", () => {
  it("round-trips and rejects anything else", () => {
    expect(chipId(42)).toBe("tx:42");
    expect(parseChipId("tx:42")).toBe(42);
    expect(parseChipId("tx:")).toBeNull();
    expect(parseChipId("ACCT-1")).toBeNull();
    expect(parseChipId("tx:4x")).toBeNull();
  });
});

describe("formatAge", () => {
  it("formats minutes, hours and days", () => {
    const t = Date.parse("2022-09-09T00:00:00Z");
    expect(formatAge("2022-09-09T00:00:00Z", t + 7 * 60000)).toBe("7m");
    expect(formatAge("2022-09-09T00:00:00Z", t + 5 * 3600000 + 12 * 60000)).toBe("5h 12m");
    expect(formatAge("2022-09-09T00:00:00Z", t + (3 * 24 + 4) * 3600000)).toBe("3d 4h");
  });
});
