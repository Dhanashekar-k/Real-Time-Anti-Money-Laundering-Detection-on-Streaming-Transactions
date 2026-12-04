// Mirrors services/api/models.py. What a mode withholds arrives as null; the UI never asks again.

export type Mode = "baseline" | "assisted";
export type Decision = "escalate" | "dismiss";

export interface CaseRow {
  case_id: number;
  bank_id: string;
  subject: string;
  case_day: string; // ISO date
  status: string;
  max_score: number;
  n_alerts: number;
  created_at: string; // ISO datetime
  mode: Mode | null;
  position: number | null;
  practice: boolean | null;
}

export interface CaseList {
  cases: CaseRow[];
  next_cursor: string | null;
}

export interface Contribution {
  feature: string;
  value: number;
  contribution: number;
}

export interface AlertOut {
  tx_id: number;
  event_ts_ms: number;
  sender: string;
  receiver: string;
  amount_usd_cents: number;
  score: number;
  threshold: number;
  threshold_version: string;
  model_version: string;
  feature_values: Record<string, unknown> | null;
  top_contribs: Contribution[] | null;
}

export interface NodeOut {
  account: string;
  bank: string;
  hop: number;
  profile: Record<string, unknown> | null;
}

export interface EdgeOut {
  tx_id: number;
  event_ts_ms: number;
  sender: string;
  receiver: string;
  amount_usd_cents: number;
  payment_currency: string;
  receiving_currency: string;
  payment_format: string;
  alerted: boolean;
}

export interface EvidenceOut {
  as_of_ts_ms: number | null;
  truncated: boolean;
  total_edges: number | null;
  edges: EdgeOut[];
  nodes: NodeOut[] | null;
}

export interface FindingOut {
  statement: string;
  tx_ids: number[];
  accounts: string[];
  amounts_usd: number[];
}

export interface DraftOut {
  draft_id: number;
  model: string;
  prompt_version: string;
  created_at: string;
  validator_status: string;
  validator_errors: unknown[];
  narrative: string;
  summary: string;
  pattern_type: string;
  pattern_rationale: string;
  findings: FindingOut[];
  open_questions: string[];
  evidence_limitations: string;
  unverified_fields: string[];
}

export interface AuditOut {
  at: string;
  actor: string;
  action: string;
  payload: Record<string, unknown>;
}

export interface CaseDetail {
  case_id: number;
  bank_id: string;
  subject: string;
  case_day: string;
  status: string;
  max_score: number;
  created_at: string;
  ui_mode: Mode;
  mode_forced: boolean;
  practice: boolean | null;
  position: number | null;
  alerts: AlertOut[];
  evidence: EvidenceOut | null;
  draft: DraftOut | null;
  audit: AuditOut[];
  decided: boolean;
  reason_codes: Record<string, string[]>;
}

export interface DecisionIn {
  decision: Decision;
  reason_code: string;
  edited_narrative?: string;
  ui_mode: Mode;
}

export interface DecisionOut {
  decision_id: number;
  case_id: number;
  decided_at: string;
  view_started_at: string;
  ui_mode: Mode;
  edit_distance_ratio: number | null;
}

export interface StudyEventIn {
  case_id: number;
  reviewer: string;
  ui_mode: Mode;
  event: "view_start" | "decision";
}

export interface LikertIn {
  trusted_summary: number;
  graph_helped: number;
  would_use: number;
}

export interface Identity {
  reviewer: string;
  bank: string;
}
