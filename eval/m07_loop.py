"""The minimum closed loop of M07, step by step, with its evidence (D72).

    uv run python -m eval.m07_loop setup            (new case database, one case, its saved draft)
    uv run python -m eval.m07_loop decide           (one SYNTHETIC decision, as aml_api)
    make retrain AS_OF=<case day> DB=aml_m07_hi_small        (build, retrain, gate: a real verdict)
    uv run python -m eval.m07_degraded  +  ml.promote        (a real rejection)
    uv run python -m eval.m07_loop report --loop-run-dir D --degraded-run-dir D \
        --earlier-run-dir D --no-change-run-dir D --aliases-before F
                                                        (after eval.m07_retrain_noise has run)

A pass is left HELD: nothing here moves the serving alias.

What it is not: there is no UI and no HTTP API, the case is copied from the M06 case database, the
draft is a reply M06 already paid for (no model is called), and the decision is made by this script
with a fixed outcome. No number from it describes a human reviewer.

The M06 database is only read. The case is chosen by a rule that reads no outcome of any kind: the
lowest case id of the earliest day with evidence whose saved Sonnet reply passes today's
validator. Case 12 is skipped because its entry in the eval's sample file, which says what kind
of case it is, was printed while this script was being written.
"""

from __future__ import annotations

import argparse
import json
import math
import os
import subprocess
import sys
from collections.abc import Callable, Collection, Sequence
from dataclasses import replace
from pathlib import Path
from typing import Any

from batch.spark import common
from ml import registry

DS = "hi_small"
SOURCE_DB = "aml_m06_hi_small"
TARGET_DB = "aml_m07_hi_small"
REPLIES = "results/M06/hi_small/agent_eval_calls.jsonl"
REQUESTS = "results/M06/hi_small/agent_eval_requests.jsonl"
SKIPPED_CASES = frozenset({12})
REVIEWER = "synthetic-analyst"
DECISION = ("escalate", "other_suspicious")  # fixed before any case or draft was chosen


def choose_case(
    cases: Sequence[tuple[int, str]], passes: Callable[[int], bool], *, skip: Collection[int]
) -> tuple[int, str]:
    """(case_id, day): the lowest passing id of the earliest day. It never moves to a later day."""
    first_day = min(day for _, day in cases)
    for case_id in sorted(c for c, day in cases if day == first_day):
        if case_id not in skip and passes(case_id):
            return case_id, first_day
    raise RuntimeError(f"no case of {first_day} has a saved reply that passes the validator")


def _out(name: str) -> Path:
    return common.ROOT / "results" / "M07" / DS / "loop" / name


def _read(path: Path) -> Any:
    return json.loads(path.read_text())


def _rows(conn: Any, sql: str, params: Sequence[Any] = ()) -> list[dict[str, Any]]:
    cur = conn.execute(sql, params)
    names = [d.name for d in cur.description]
    return [dict(zip(names, row, strict=True)) for row in cur.fetchall()]


def _insert(conn: Any, table: str, row: dict[str, Any]) -> None:
    from psycopg import sql
    from psycopg.types.json import Jsonb

    values = [Jsonb(v) if isinstance(v, dict | list) else v for v in row.values()]
    conn.execute(
        sql.SQL("INSERT INTO {} ({}) VALUES ({})").format(
            sql.Identifier(table),
            sql.SQL(", ").join(map(sql.Identifier, row)),
            sql.SQL(", ").join(sql.Placeholder() * len(row)),
        ),
        values,
    )


# --- setup ----------------------------------------------------------------------------------------


def setup() -> Path:
    from anthropic.types import Message
    from psycopg.types.json import Jsonb

    from eval.m06_populate_cases import create_case_database
    from services.agent import client, drafts, evidence, prompt
    from services.common import db, thresholds

    prices = client.load_prices()
    prompt_version = client.AgentConfig.default().prompt_version
    replies = {
        r["custom_id"]: r for r in map(json.loads, (common.ROOT / REPLIES).read_text().splitlines())
    }
    requests = {
        r["case_id"]: r["user"]
        for r in map(json.loads, (common.ROOT / REQUESTS).read_text().splitlines())
    }
    source = db.service_pool(dbname=SOURCE_DB, max_size=1)
    try:
        with source.connection() as conn:
            conn.read_only = True  # M06's database is evidence: never written
            candidates = conn.execute(
                "SELECT c.case_id, c.case_day::text FROM cases c "
                "JOIN case_evidence e ON e.case_id = c.case_id"
            ).fetchall()
            attempts: dict[int, Any] = {}

            def passes(case_id: int) -> bool:
                reply = replies.get(f"first_sonnet-{case_id}")
                if reply is None or reply["result_type"] != "succeeded":
                    return False
                found, _ = evidence.load_evidence(conn, case_id)
                attempt = client.read_reply(
                    Message.model_validate(reply["message"]),
                    client.CaseContext(system="", user="", evidence=found),
                    prices,
                    model=reply["model"],
                    number=1,
                    latency_ms=0,
                    batch=reply["mode"] == "batch",
                )
                # a batch reply has no latency: stored as NULL, not as a 0 nobody measured
                attempts[case_id] = replace(attempt, latency_ms=reply.get("latency_ms"))
                return attempt.status == "pass"

            case_id, day = choose_case(candidates, passes, skip=SKIPPED_CASES)
            case = _rows(conn, "SELECT * FROM cases WHERE case_id = %s", (case_id,))[0]
            alerts = _rows(
                conn, "SELECT * FROM alerts WHERE case_id = %s ORDER BY tx_id", (case_id,)
            )
            stored = _rows(conn, "SELECT * FROM case_evidence WHERE case_id = %s", (case_id,))[0]
            found, _ = evidence.load_evidence(conn, case_id)
            summaries, total = drafts.load_alert_summaries(conn, case_id)
    finally:
        source.close()
    same_request = requests.get(case_id) == prompt.render_user(
        found, summaries, total, prompt_version
    )
    if not same_request:
        raise RuntimeError(
            f"case {case_id}: the saved reply answered another request than today's evidence gives"
        )

    create_case_database(TARGET_DB, recreate=False)
    custom_id = f"first_sonnet-{case_id}"
    target = db.service_pool(dbname=TARGET_DB, max_size=1)
    try:
        seeded = thresholds.seed_from_yaml(target, DS, mode="f1_optimal")
        with target.connection() as conn, conn.transaction():
            _insert(conn, "cases", {**case, "status": "open"})
            conn.execute(
                "SELECT setval(pg_get_serial_sequence('cases', 'case_id'), %s)", (case_id,)
            )
            for alert in alerts:  # created now, so the later review covers them
                _insert(conn, "alerts", {k: v for k, v in alert.items() if k != "created_at"})
            _insert(conn, "case_evidence", {k: v for k, v in stored.items() if k != "built_at"})
            conn.execute(
                "INSERT INTO audit_log (case_id, actor, action, payload) VALUES (%s, %s, %s, %s)",
                (case_id, "system:m07_setup", "case_copied", Jsonb({"from_db": SOURCE_DB})),
            )
            drafts.store_attempts(conn, case_id, prompt_version, [attempts[case_id]])
            drafts.finish_case(
                conn,
                case_id,
                "ready",
                {"replayed_from": REPLIES, "custom_id": custom_id, "new_api_calls": 0},
            )
            draft_id = conn.execute(
                "SELECT draft_id FROM case_drafts WHERE case_id = %s", (case_id,)
            ).fetchone()[0]
    finally:
        target.close()

    out = _out("setup.json")
    common.write_json(
        out,
        {
            **common.provenance(),
            "dataset": DS,
            "config": {
                "case_rule": "lowest case_id of the earliest day with evidence whose saved "
                "Sonnet reply passes the validator",
                "skipped_cases": sorted(SKIPPED_CASES),
            },
            "case_db": TARGET_DB,
            "copied_from_db": SOURCE_DB,
            "case": {
                "case_id": case_id,
                "bank_id": case["bank_id"],
                "case_day": day,
                "alerts": [
                    {
                        k: a[k]
                        for k in (
                            "tx_id",
                            "event_ts_ms",
                            "score",
                            "threshold",
                            "model_version",
                            "threshold_version",
                        )
                    }
                    for a in alerts
                ],  # fmt: skip
            },
            "draft": {
                "draft_id": draft_id,
                "source_file": REPLIES,
                "custom_id": custom_id,
                "model": attempts[case_id].model,
                "prompt_version": prompt_version,
                "validator_status": attempts[case_id].status,
                "saved_request_equals_todays": same_request,
                "new_api_calls": 0,
                "original_cost_usd_paid_in_m06": str(attempts[case_id].cost_usd),
            },
            "thresholds_seeded": seeded,
        },
    )
    return out


# --- the synthetic decision -----------------------------------------------------------------------


def decide() -> Path:
    from services.common import db, decisions

    prepared = _read(_out("setup.json"))
    case_id, bank = prepared["case"]["case_id"], prepared["case"]["bank_id"]
    who = {"bank_id": bank, "role": "analyst", "reviewer": REVIEWER, "case_id": case_id}
    what = {
        "decision": DECISION[0],
        "reason_code": DECISION[1],
        "draft_id": prepared["draft"]["draft_id"],
    }
    refusals: dict[str, str] = {}
    pool = db.api_pool(dbname=TARGET_DB, max_size=1)
    try:
        with pool.connection() as conn:
            connected = _rows(
                conn,
                "SELECT current_user AS user, rolbypassrls FROM pg_roles "
                "WHERE rolname = current_user",
            )[0]
        decisions.record_view_start(pool, **who)
        recorded = decisions.record_decision(pool, **who, **what)
        try:
            decisions.record_decision(pool, **who, **what)
        except decisions.AlreadyDecided as exc:
            refusals["second_decision"] = str(exc)
        other = "B" if bank != "B" else "A"
        try:
            decisions.record_view_start(pool, **{**who, "bank_id": other})
        except decisions.CaseNotFound as exc:
            refusals[f"same_case_as_bank_{other}"] = str(exc)
    finally:
        pool.close()
    if len(refusals) != 2:
        raise RuntimeError(f"a refusal that must happen did not: got {sorted(refusals)}")

    service = db.service_pool(dbname=TARGET_DB, max_size=1)
    try:
        with service.connection() as conn:
            row = _rows(conn, "SELECT * FROM decisions WHERE case_id = %s", (case_id,))
            audit = _rows(
                conn, "SELECT * FROM audit_log WHERE case_id = %s ORDER BY audit_id", (case_id,)
            )
            status = conn.execute(
                "SELECT status FROM cases WHERE case_id = %s", (case_id,)
            ).fetchone()[0]
    finally:
        service.close()
    out = _out("decision.json")
    common.write_json(
        out,
        {
            **common.provenance(),
            "dataset": DS,
            "config": {"rule": f"fixed: {DECISION[0]} / {DECISION[1]}, whatever the case shows"},
            "synthetic": True,
            "connected_as": connected,
            "decision_id": recorded.decision_id,
            "decision_rows": row,
            "audit_rows": audit,
            "case_status_after": status,
            "refusals": refusals,
        },
    )
    return out


# --- the report -----------------------------------------------------------------------------------


def _attestation(version: str) -> dict[str, Any]:
    from services.common import provenance

    try:
        provenance.check_provenance(DS, version=version)
    except provenance.ProvenanceError as exc:
        return {"version": version, "attestable": False, "problems": str(exc).splitlines()[1:]}
    return {"version": version, "attestable": True, "problems": []}


def _loop_tables() -> dict[str, int]:
    from services.common import db

    pool = db.service_pool(dbname=TARGET_DB, max_size=1)
    try:
        with pool.connection() as conn:
            return {
                t: conn.execute(f"SELECT count(*) FROM {t}").fetchone()[0]  # fixed names below
                for t in ("decisions", "draft_feedback", "qa_samples", "approvals")
            }
    finally:
        pool.close()


def gate_rule_of(verdict: dict[str, Any]) -> str:
    return str(verdict["config"].get("gate_rule", {}).get("version", "1"))


def kind_of(verdict: dict[str, Any]) -> str:
    degraded = "degradation" in verdict["challenger"]["build"]
    return "deliberately_degraded" if degraded else "loop_challenger"


def check_verdicts(loop: dict[str, Any], degraded: dict[str, Any]) -> str:
    """Both must be real verdicts under the current gate rule, and the degraded one a rejection.
    Returns the loop's outcome."""
    from ml import promote

    if loop["dry_run"] or degraded["dry_run"]:
        raise RuntimeError("a preview (dry run) is not a verdict")
    for name, verdict in (("loop", loop), ("degraded", degraded)):
        if gate_rule_of(verdict) != promote.GATE_RULE:
            raise RuntimeError(f"the {name} verdict is under gate rule {gate_rule_of(verdict)}")
        if not verdict["promote"] and not verdict["reasons"]:
            raise RuntimeError(f"the {name} rejection has no reasons")
    if degraded["promote"]:
        raise RuntimeError("the degraded model passed: that is not a rejection path")
    return "passed" if loop["promote"] else "rejected"


def check_serving(verdict: dict[str, Any], before: str, after: str) -> None:
    if (before != after) != bool(verdict["serving_alias_moved"]):
        raise RuntimeError(
            f"the serving alias went from {before} to {after}, but the verdict says "
            f"serving_alias_moved={verdict['serving_alias_moved']}"
        )


def serving_state(
    verdict: dict[str, Any],
    *,
    guard_written: bool,
    threshold_models: Sequence[str],
    approvals: int,
) -> dict[str, Any]:
    """Where the verdict left serving, and for a held pass what it is waiting for."""
    challenger = str(verdict["challenger"]["model_version"])
    state = "moved" if verdict["serving_alias_moved"] else "unchanged"
    out: dict[str, Any] = {"state": "held" if verdict["held"] else state}
    if verdict["held"]:
        out["held_because"] = (
            "the scorer's swap guard is unwritten"
            if not guard_written
            else "recorded as held when the guard was unwritten; --move-held has not run"
        )
    return {
        **out,
        "bank_thresholds_name_model": sorted(set(threshold_models)),
        "thresholds_approved_for_challenger": challenger in threshold_models,
        "approval_requests_filed": approvals,
    }


def noise_context(noise: dict[str, Any], verdict: dict[str, Any]) -> dict[str, Any]:
    """The measured retraining noise (D73) beside the margins it should be read against."""
    from ml import promote

    k = promote.SEED_MEMBERS
    return {
        "seed_noise": noise["summary"],
        "standard_error_of_a_5_seed_mean": {
            metric: block["std"] / math.sqrt(k) for metric, block in noise["summary"].items()
        },
        "no_change_control": noise["no_change_control"],
        "loop_margins": verdict["margins"],
        "tolerances": verdict["config"]["tolerances"],
        "caveat": "seed noise only: the champion is one model, and the gate set's sampling noise "
        "is TBD (not measured); a bootstrap test is future work (D73)",
    }


def no_change_gate(preview: dict[str, Any], noise: dict[str, Any]) -> dict[str, Any]:
    """All the gate's checks on a retrain that adds nothing: a preview on the champion's rows."""
    from ml import promote

    if not preview["dry_run"] or gate_rule_of(preview) != promote.GATE_RULE:
        raise RuntimeError("the control is a preview (dry run) under the current gate rule")
    sources = preview["challenger"]["build"]["by_source"]
    want = {k: noise["config"][f"train_{k}"] for k in ("rows", "positives")}
    got = {k: sources.get("ground_truth", {}).get(k) for k in want}
    if set(sources) != {"ground_truth"} or got != want:
        raise RuntimeError(f"the control's rows are not the champion's: {sources}")
    same = all(
        abs(member[m] - run[m]) <= 1e-9
        for member, run in zip(preview["seeds"], noise["runs"], strict=False)
        for m in ("pr_auc", "f1")
    )
    return {
        "model_version": preview["challenger"]["model_version"],
        "checks_passed": {c["name"]: c["passed"] for c in preview["checks"]},
        "would_pass": preview["promote"],
        "margins": preview["margins"],
        "reasons": preview["reasons"],
        "same_seed_metrics_as_the_noise_run": same,
    }


def gate_finding(control: dict[str, Any], outcome: str) -> dict[str, Any]:
    """What the loop's verdict may be read as, given what the gate does with nothing new."""
    if not control["would_pass"]:
        failed = ", ".join(n for n, ok in control["checks_passed"].items() if not ok)
        reading = (
            f"The gate rejects a retrain that adds no rows (fails: {failed}), so it is not "
            "self-consistent against this champion. "
            + (
                "The loop's rejection is not evidence that the new rows hurt the model."
                if outcome == "rejected"
                else "The loop's pass is not evidence that the new rows helped the model."
            )
        )
    elif outcome == "rejected":
        reading = (
            "The gate passes a retrain that adds no rows, and rejected this one. One verdict "
            "against one champion does not show that the added rows caused the difference."
        )
    else:
        reading = (
            "The gate passes a retrain that adds no rows, and passed this one. A pass means not "
            "worse beyond the tolerance, never that it is better."
        )
    return {"gate_passes_a_retrain_with_no_new_rows": control["would_pass"], "reading": reading}


def loop_clauses(outcome: str, verdict: dict[str, Any], served: bool) -> list[dict[str, Any]]:
    version = verdict["challenger"]["model_version"]
    if outcome == "rejected":
        third = {
            "met": True,
            "why": f"the gate rejected the loop's own challenger (v{version}) and logged why; no "
            "new version is serving",
        }
    elif served:
        third = {"met": True, "why": "an app serves the new version"}
    else:
        third = {
            "met": False,
            "why": f"the loop's verdict is a pass for v{version} that no app serves; earlier "
            "logged rejections are not this verdict",
        }
    return [
        {"clause": "the full loop runs on screen", "met": False,
         "why": "no UI and no API: driven from the command line, no screenshots"},
        {"clause": "alert -> draft -> decision -> retrain -> gate", "met": "mechanically",
         "why": "one case copied from the M06 database, a draft replayed from an M06 reply, a "
         "SYNTHETIC decision; retrain and gate ran for real"},
        {"clause": "new version serving, or a logged rejection", **third},
        {"clause": "agent_eval.json holds every number above", "met": False,
         "why": "TBD (not measured): tool-using agent comparison (cut in M06), prequential F1, "
         "QA-sample miss-rate estimate; gate decisions are in these M07 files, not in it"},
    ]  # fmt: skip


def running_apps() -> list[str]:
    """The scorer and alert service that are alive: started by `make apps`, or by hand."""
    from ops import apps

    modules = {"scorer": "services.scorer.main", "alerts": "services.alerts.main"}
    found = []
    for name, module in modules.items():
        pid = apps.read_pid(name)
        by_pid = bool(pid and apps.alive(pid))
        by_name = subprocess.run(["pgrep", "-f", module], capture_output=True).returncode == 0
        if by_pid or by_name:
            found.append(name)
    return found


def _threshold_models() -> list[str]:
    from services.common import db, thresholds

    pool = db.service_pool(dbname=TARGET_DB, max_size=1)
    try:
        return [t.model_version for t in thresholds.load(pool).values()]
    finally:
        pool.close()


def report(
    loop_dir: Path,
    degraded_dir: Path,
    earlier_dirs: Sequence[Path],
    control_dir: Path,
    aliases_before: Path,
) -> tuple[Path, Path]:
    import mlflow
    from mlflow import MlflowClient

    from eval.m07_stop_a import registry_state
    from ml import promote

    mlflow.set_tracking_uri(os.environ.get("MLFLOW_TRACKING_URI", "http://localhost:5001"))
    prepared, decided = _read(_out("setup.json")), _read(_out("decision.json"))
    trained = _read(loop_dir / "train.json")
    degraded = _read(degraded_dir / "train.json")
    verdict, rejected = _read(loop_dir / "gate.json"), _read(degraded_dir / "gate.json")
    outcome = check_verdicts(verdict, rejected)
    earlier = [_read(d / "gate.json") for d in earlier_dirs]  # kept as history, never rewritten
    noise = _read(common.ROOT / "results" / "M07" / DS / "retrain_noise.json")
    previews = sorted(control_dir.glob("gate_dry_run_*.json"))
    if len(previews) != 1 or (control_dir / "gate.json").exists():
        raise RuntimeError(f"{control_dir}: the control is exactly one preview and no verdict")
    control = no_change_gate(_read(previews[0]), noise)
    control["record"] = str(previews[0].resolve().relative_to(common.ROOT))
    finding = gate_finding(control, outcome)
    build = _read(
        common.ROOT / "results" / "M07" / DS / "builds" / f"{trained['build']['build_id']}.json"
    )
    analyst = build["by_source"].get("analyst_decision", {"rows": 0, "positives": 0})
    if analyst["rows"] != len(prepared["case"]["alerts"]):
        raise RuntimeError("the training set does not hold the decided case's alerts")
    counts = _loop_tables()
    before = _read(aliases_before)
    after = registry_state(MlflowClient())
    serving_before = before["aliases"][registry.SCORER_ALIAS]
    serving_after = after["aliases"][registry.SCORER_ALIAS]
    check_serving(verdict, serving_before, serving_after)
    attested = _attestation(serving_after)
    running = running_apps()
    served = serving_after != serving_before and bool(running) and attested["attestable"]

    prov = common.provenance()
    loop_path = common.ROOT / "results" / "M07" / DS / "loop_run.json"
    common.write_json(
        loop_path,
        {
            **prov,
            "dataset": DS,
            "config": {"case_db": TARGET_DB, "as_of": trained["config"]["as_of"]},
            "what_is_simulated": [
                "the case was copied from the M06 case database, not raised by a live replay",
                "the draft is a saved M06 reply; no model was called",
                "the decision is synthetic, with a fixed outcome",
                "no UI, no HTTP API, no Airflow: ops.nightly ran the steps",
            ],
            "outcome": outcome,
            "alert_and_draft": prepared,
            "decision": decided,
            "retrain": {
                "model_version": trained["selection"]["model_version"],
                "build_id": build["build_id"],
                "rows": build["rows"],
                "positives": build["positives"],
                "by_source": build["by_source"],
                "decision_rows_offered": build["decision_rows_offered"],
                "test_period_ground_truth_rows": build["test_period_ground_truth_rows"],
                "train": trained,
            },
            "gate_loop_challenger": verdict,
            "gate_degraded_challenger": {
                "model": degraded["build"],
                "gate_rule": gate_rule_of(rejected),
                "verdict": rejected,
            },
            "earlier_verdicts": [
                {
                    "kind": kind_of(v),
                    "gate_rule": gate_rule_of(v),
                    "superseded_by": "D73",
                    "verdict": v,
                }
                for v in earlier
            ],
            "real_pass_verdicts": [
                v["challenger"]["model_version"]
                for v in (*earlier, verdict, rejected)
                if v["promote"]
            ],
            "gate_noise_context": {
                "source": f"results/M07/{DS}/retrain_noise.json",
                **noise_context(noise, verdict),
                "no_change_control_through_the_gate": control,
                "finding": finding,
            },
            "serving": {
                "alias": registry.SCORER_ALIAS,
                "before": serving_before,
                "after": serving_after,
                "moved": serving_after != serving_before,
                **serving_state(
                    verdict,
                    guard_written=promote.swap_guard_written(),
                    threshold_models=_threshold_models(),
                    approvals=counts["approvals"],
                ),
                "swap_guard_written": promote.swap_guard_written(),
                "apps_running": running,
                "attestation_of_serving_version": attested,
                "registry_before": before,
                "registry_after": after,
            },
            "phase4_exit_gate": {
                "met": False,
                "clauses": loop_clauses(outcome, verdict, served),
            },
        },
    )
    tbd = "TBD (not measured)"
    verdicts = [(kind_of(v), v) for v in (*earlier, verdict, rejected)]
    hitl = loop_path.parent / "hitl.json"
    common.write_json(
        hitl,
        {
            **prov,
            "dataset": DS,
            "config": {"case_db": TARGET_DB},
            "note": "No human reviewed anything here. Nothing in this file measures reviewer "
            "behaviour.",
            "rows_in_the_case_db": counts,
            "loop_1_decisions": {
                "status": "run once, synthetic",
                "decisions_recorded": counts["decisions"],
                "synthetic_decisions": counts["decisions"],
                "human_decisions": 0,
                "reviewers": sorted({r["reviewer"] for r in decided["decision_rows"]}),
                "refusals_exercised": sorted(decided["refusals"]),
                "real_gate_verdicts": [
                    {
                        "model_version": v["challenger"]["model_version"],
                        "kind": kind,
                        "gate_rule": gate_rule_of(v),
                        "verdict": "passed" if v["promote"] else "rejected",
                        "held": v["held"],
                        "reasons": v["reasons"],
                    }
                    for kind, v in verdicts
                ],
                "gate_finding": finding,
                "serving_state": serving_state(
                    verdict,
                    guard_written=promote.swap_guard_written(),
                    threshold_models=_threshold_models(),
                    approvals=counts["approvals"],
                ),
            },
            "loop_2_draft_feedback": {
                "status": "not built (cut from this run)",
                "draft_accept_edit_reject_rates": tbd,
                "reason_code_distribution": tbd,
                "regression_set_size": tbd,
                "prompt_gate_decisions": tbd,
            },
            "loop_3_qa_sample": {
                "status": "not built (cut from this run)",
                "miss_rate_estimate_real_reviews": tbd,
                "miss_rate_estimate_simulated_reviews": tbd,
                "true_count_in_band": tbd,
            },
            "loop_4_operating_point": {
                "status": "not built (cut from this run)",
                "threshold_changes_proposed_approved_rejected": tbd,
                "median_time_to_approval": tbd,
            },
        },
    )
    return loop_path, hitl


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    sub = p.add_subparsers(dest="command", required=True)
    sub.add_parser("setup")
    sub.add_parser("decide")
    rep = sub.add_parser("report")
    rep.add_argument("--loop-run-dir", required=True, type=Path)
    rep.add_argument("--degraded-run-dir", required=True, type=Path)
    rep.add_argument("--earlier-run-dir", action="append", default=[], type=Path)
    rep.add_argument("--no-change-run-dir", required=True, type=Path)
    rep.add_argument("--aliases-before", required=True, type=Path)
    args = p.parse_args(argv)
    if args.command == "setup":
        print(setup())
    elif args.command == "decide":
        print(decide())
    else:
        print(
            report(
                args.loop_run_dir,
                args.degraded_run_dir,
                args.earlier_run_dir,
                args.no_change_run_dir,
                args.aliases_before,
            )
        )
    return 0


if __name__ == "__main__":
    sys.exit(main())
