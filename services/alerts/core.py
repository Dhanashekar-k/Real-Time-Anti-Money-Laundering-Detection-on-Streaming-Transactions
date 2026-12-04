"""The alert service's database logic (M05): idempotent alerts, one case per sender and UTC day.

`process_batch` runs inside ONE transaction the caller opened (`pool.connection()` +
`conn.transaction()`), so a batch commits whole or not at all. The caller then commits the Kafka
offsets AFTER the transaction. A crash between the two replays the batch; `ON CONFLICT (tx_id) DO
NOTHING` makes the replay a no-op, and a suppressed duplicate writes nothing (no case touch, no
audit row). That is the effectively-once argument of M05.
"""

from __future__ import annotations

import json
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from datetime import UTC, datetime
from typing import Any

from services.common.thresholds import Threshold

ACTOR = "system:alerts"


class ThresholdModelMismatch(RuntimeError):
    """A score of a model its bank's threshold was not tuned for; nothing was written."""


@dataclass
class BatchResult:
    alerts_created: int = 0
    duplicates_suppressed: int = 0
    cases_created: int = 0
    below_threshold: int = 0
    no_threshold: int = 0
    threshold_model_mismatch: int = 0  # score of another model than the threshold was tuned for
    db_seconds: float = 0.0  # the batch's database work, set by the loop
    records_in: int = 0  # scores in the batch, set by the loop
    candidate_gap: int = 0  # alerts whose score was not a candidate: no features were attached
    latencies_ms: list[int] = field(default_factory=list)  # of the alerts created in this batch
    alerts_by_bank: dict[str, int] = field(default_factory=dict)  # alerts_created, per bank_id

    def add(self, other: BatchResult) -> None:
        for f in self.__dataclass_fields__:
            if f == "alerts_by_bank":
                for bank, n in other.alerts_by_bank.items():
                    self.alerts_by_bank[bank] = self.alerts_by_bank.get(bank, 0) + n
            else:
                setattr(self, f, getattr(self, f) + getattr(other, f))


def case_day(event_ts_ms: int):
    return datetime.fromtimestamp(event_ts_ms / 1000, UTC).date()


_INSERT_ALERT = """
INSERT INTO alerts (tx_id, bank_id, sender_key, receiver_key, event_ts_ms, amount_paid_usd_cents,
                    score, threshold, threshold_version, model_name, model_version, spec_version,
                    feature_values, top_contribs, replay_emit_ts_ms, connector_ts_ms,
                    features_ts_ms, scored_ts_ms, alert_ts_ms, latency_ms)
VALUES (%(tx_id)s, %(bank_id)s, %(sender_key)s, %(receiver_key)s, %(event_ts_ms)s,
        %(amount_paid_usd_cents)s, %(score)s, %(threshold)s, %(threshold_version)s,
        %(model_name)s, %(model_version)s, %(spec_version)s, %(feature_values)s::jsonb,
        %(top_contribs)s::jsonb, %(replay_emit_ts_ms)s, %(connector_ts_ms)s, %(features_ts_ms)s,
        %(scored_ts_ms)s, %(alert_ts_ms)s, %(latency_ms)s)
ON CONFLICT (tx_id) DO NOTHING
RETURNING tx_id
"""

# `(xmax = 0)` tells an inserted row from an updated one in an upsert ([Likely] per the manual); the
# test suite pins it on Postgres 17 (`test_case_grouping`, `test_alert_idempotency`).
_UPSERT_CASE = """
INSERT INTO cases (bank_id, subject_key, case_day, status, max_score)
VALUES (%s, %s, %s, 'open', %s)
ON CONFLICT (bank_id, subject_key, case_day)
DO UPDATE SET max_score = GREATEST(cases.max_score, EXCLUDED.max_score), updated_at = now()
RETURNING case_id, (xmax = 0) AS created
"""


def process_batch(
    conn: Any,
    scores: Sequence[Mapping[str, Any]],
    thresholds: Mapping[str, Threshold],
    names_by_spec: Mapping[int, Sequence[str]],
    now_ms: int,
    allow_model_mismatch: bool = False,
) -> BatchResult:
    """Turn the scores at or above their bank's threshold into alerts, cases and draft jobs."""
    res = BatchResult()
    # a fixed order: two consumers touching the same cases in different orders can deadlock
    for s in sorted(
        scores,
        key=lambda x: (x["bank_id"], x["sender_key"], case_day(x["event_ts_ms"]), x["tx_id"]),
    ):
        thr = thresholds.get(s["bank_id"])
        if thr is None:
            res.no_threshold += 1  # never guess a threshold for a bank we do not know
            continue
        # checked BEFORE the score test: a below-threshold verdict of another model's scale is
        # as meaningless as an above-threshold one
        mismatch = s["model_version"] != thr.model_version
        if mismatch:
            res.threshold_model_mismatch += 1
            if not allow_model_mismatch:
                # Not skipped: skipping would commit the offsets past the score and the alert
                # would never exist (review finding). Raising rolls the batch back, the service
                # stops, and the batch is read again once `bank_thresholds` names this model.
                raise ThresholdModelMismatch(
                    f"tx {s['tx_id']}: scored by model {s['model_version']}, bank "
                    f"{s['bank_id']}'s threshold {thr.version} was tuned for model "
                    f"{thr.model_version}"
                )
        if s["score"] < thr.value:
            res.below_threshold += 1
            continue
        names = names_by_spec[s["spec_version"]]
        if s["is_candidate"]:
            if len(s["values"]) != len(names):
                raise ValueError(f"tx {s['tx_id']}: {len(s['values'])} values, {len(names)} names")
            feature_values = dict(zip(names, s["values"], strict=True))
        else:
            feature_values = {}
            res.candidate_gap += 1
        replay = s.get("replay_emit_ts_ms")
        row = {
            **{k: s[k] for k in (
                "tx_id", "bank_id", "sender_key", "receiver_key", "event_ts_ms",
                "amount_paid_usd_cents", "score", "model_name", "model_version", "spec_version",
                "connector_ts_ms", "features_ts_ms", "scored_ts_ms",
            )},
            "threshold": thr.value,
            "threshold_version": thr.version,
            "feature_values": json.dumps(feature_values),
            "top_contribs": json.dumps(list(s["top_contribs"])),
            "replay_emit_ts_ms": replay,
            "alert_ts_ms": now_ms,
            "latency_ms": None if replay is None else now_ms - replay,
        }  # fmt: skip
        if conn.execute(_INSERT_ALERT, row).fetchone() is None:
            res.duplicates_suppressed += 1
            continue
        res.alerts_created += 1
        res.alerts_by_bank[s["bank_id"]] = res.alerts_by_bank.get(s["bank_id"], 0) + 1
        if row["latency_ms"] is not None:
            res.latencies_ms.append(row["latency_ms"])
        case_id, created = conn.execute(
            _UPSERT_CASE,
            (s["bank_id"], s["sender_key"], case_day(s["event_ts_ms"]), s["score"]),
        ).fetchone()
        conn.execute("UPDATE alerts SET case_id = %s WHERE tx_id = %s", (case_id, s["tx_id"]))
        if created:
            res.cases_created += 1
            conn.execute(
                "INSERT INTO case_jobs (case_id, kind) VALUES (%s, 'draft') "
                "ON CONFLICT (case_id, kind) DO NOTHING",
                (case_id,),
            )
        conn.execute(
            "INSERT INTO audit_log (case_id, actor, action, payload) "
            "VALUES (%s, %s, %s, %s::jsonb)",
            (
                case_id,
                ACTOR,
                "alert_attached",
                json.dumps(
                    {
                        "tx_id": s["tx_id"],
                        "score": s["score"],
                        "threshold_version": thr.version,
                        "model_version": s["model_version"],
                        **({"threshold_model_version": thr.model_version} if mismatch else {}),
                    }
                ),
            ),
        )
    return res
