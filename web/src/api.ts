// Typed client for the review API. Every request carries X-Reviewer and X-Bank.
import type {
  CaseDetail,
  CaseList,
  DecisionIn,
  DecisionOut,
  Identity,
  LikertIn,
  Mode,
} from "./types";

const KEY = "aml-review-identity";
let memory: Identity | null = null;

export function loadIdentity(): Identity | null {
  if (memory) return memory;
  try {
    const raw = localStorage.getItem(KEY);
    if (raw) {
      const v = JSON.parse(raw) as Partial<Identity>;
      if (typeof v.reviewer === "string" && v.reviewer && typeof v.bank === "string") {
        memory = { reviewer: v.reviewer, bank: v.bank };
      }
    }
  } catch {
    /* storage unavailable: fall back to memory */
  }
  return memory;
}

export function saveIdentity(id: Identity | null): void {
  memory = id;
  try {
    if (id) localStorage.setItem(KEY, JSON.stringify(id));
    else localStorage.removeItem(KEY);
  } catch {
    /* ignore */
  }
}

export class ApiError extends Error {
  readonly status: number;
  constructor(status: number, message: string) {
    super(message);
    this.status = status;
  }
}

/** A plain-language message for the statuses the decision form can meet. */
export function describeError(e: unknown): string {
  if (e instanceof ApiError) {
    if (e.status === 409) return `Not accepted (409): ${e.message}`;
    if (e.status === 422) return `The server rejected the input (422): ${e.message}`;
    if (e.status === 404) return `Not found (404): ${e.message}`;
    return `Request failed (${e.status}): ${e.message}`;
  }
  return e instanceof Error ? e.message : String(e);
}

function detailText(body: unknown, fallback: string): string {
  if (body && typeof body === "object" && "detail" in body) {
    const d = (body as { detail: unknown }).detail;
    if (typeof d === "string") return d;
    return JSON.stringify(d);
  }
  return fallback;
}

async function request<T>(path: string, init: RequestInit = {}): Promise<T> {
  const id = loadIdentity();
  if (!id) throw new ApiError(401, "no reviewer name set");
  const headers: Record<string, string> = {
    "X-Reviewer": id.reviewer,
    "X-Bank": id.bank,
  };
  if (init.body !== undefined) headers["Content-Type"] = "application/json";
  const res = await fetch(`/api${path}`, { ...init, headers });
  const text = await res.text();
  let body: unknown = null;
  try {
    body = text ? JSON.parse(text) : null;
  } catch {
    body = null;
  }
  if (!res.ok) throw new ApiError(res.status, detailText(body, res.statusText));
  return body as T;
}

export interface CaseQuery {
  status?: string;
  sort: "max_score" | "age" | "case_id";
  cursor?: string;
  limit?: number;
}

export function fetchCases(q: CaseQuery): Promise<CaseList> {
  const p = new URLSearchParams({ sort: q.sort, limit: String(q.limit ?? 50) });
  if (q.status) p.set("status", q.status);
  if (q.cursor) p.set("cursor", q.cursor);
  return request<CaseList>(`/cases?${p}`);
}

export function fetchCase(caseId: number, mode: Mode): Promise<CaseDetail> {
  return request<CaseDetail>(`/cases/${caseId}?mode=${mode}`);
}

export function postViewStart(caseId: number, reviewer: string, mode: Mode): Promise<unknown> {
  return request("/study/events", {
    method: "POST",
    body: JSON.stringify({ case_id: caseId, reviewer, ui_mode: mode, event: "view_start" }),
  });
}

export function postDecision(caseId: number, body: DecisionIn): Promise<DecisionOut> {
  return request<DecisionOut>(`/cases/${caseId}/decision`, {
    method: "POST",
    body: JSON.stringify(body),
  });
}

export function postLikert(body: LikertIn): Promise<{ ok: boolean }> {
  return request<{ ok: boolean }>("/study/likert", { method: "POST", body: JSON.stringify(body) });
}
