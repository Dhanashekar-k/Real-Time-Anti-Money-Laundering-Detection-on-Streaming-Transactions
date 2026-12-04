"""The drift experiment (M08 v2): the false-alarm check, then an induced shift.

    uv run python -m ops.drift_experiment false-alarm
    uv run python -m ops.drift_experiment shift --shift bank=bank_b,from_day=2022-09-09,kind=amount_scale,factor=3

`make drift-experiment [PHASE=false-alarm|shift] [SHIFT=...]` calls this.

`false-alarm` replays an UNSHIFTED slice through the whole pipeline (connectors, Flink, scorer,
alert service: the chaos session, no faults) with the drift monitor running beside it, and writes
`results/M08/drift_false_alarm.json`: the largest daily score PSI and feature PSI per bank, which
days are valid, and whether any drift rule fired. The manual's rule: if anything crosses 0.25 here,
the bins or the thresholds are wrong and must be fixed BEFORE the shift run.

The slice starts at the first day of the data (2022-09-01), not at the first judged day. A Flink
job started on 09-06 has no history: `account_age_minutes` and the first-seen state are relative to
the job's own start, not to the dataset's, so those features would drift against the training
baseline for no reason (the first smoke run, started cold on 09-06, scored PSI 8.6 on
`r_account_age_minutes`). Days before `--judge-from` (the test period starts on 2022-09-08 at
16:12 UTC, so 2022-09-09) are written and reported but kept out of the "judged" numbers.

`shift` replays the same slice with `--shift` and writes `results/M08/drift_shift_run.json`: the
detection delay (first day with a drift alert minus the shift day), the features that crossed 0.25
and how many are amount features, and every bank-day (one file per factor:
`drift_shift_run_f<factor>.json`). `report` merges the false-alarm check and the factor sweep into
`results/M08/drift_experiment.json`. Precision, recall and the recovery through the nightly loop
are NOT measured (D29). A synthetic shift tests the monitor, not real-world drift.
"""

# ruff: noqa: E501  (the `# fmt: skip` result dicts and the shift example are single long lines)
from __future__ import annotations

import argparse
import json
import re
import signal
import sys
import time
import urllib.request
from datetime import date
from pathlib import Path
from typing import Any

from ops import chaos_session, reconcile, scratch
from services.drift import core
from stream.settings import BROKERS

ROOT = chaos_session.ROOT
DRIFT_DIR = ROOT / "results" / "M08" / "drift"
SLICE = ("2022-09-01", "2022-09-12")  # the whole history from day 1, to the sparse tail of 09-11
JUDGE_FROM = (
    "2022-09-09"  # the test period starts 2022-09-08 16:12 UTC (results/M01/hi_small/split.json)
)
SPEEDUP = 1500  # event time is not the point here: the pipeline sets the pace
DRIFT_PORT = 18205
# The monitor's grace must cover how late a record can arrive behind its own partition's watermark.
# At this replay speed that is hours of EVENT time: the first run with a 10-minute grace measured
# up to 23.6 event-hours (84,960,000 ms; features and scores, `max_lateness_ms_so_far` in its day
# files) and lost 11 % of bank A's 09-10 scores. Pipeline lag times the speedup is the event-time
# lateness, so the grace is set for this speed. 48 h leaves a margin over the 23.6 h measured; the
# run records the lateness it saw and how many records still came after their day closed.
GRACE_MIN = 48 * 60
DAY_FILE = re.compile(r"^\d{4}-\d{2}-\d{2}\.json$")


class DriftSession(chaos_session.ChaosSession):
    """The chaos session plus the drift monitor as a fifth process."""

    def __init__(self, *args: Any, out_dir: Path, **kwargs: Any) -> None:
        super().__init__(*args, **kwargs)
        self.out_dir = out_dir

    def _define_specs(self) -> None:
        super()._define_specs()
        self.specs["drift"] = chaos_session.ProcSpec(
            "services.drift.main",
            ["--topic-prefix", self.prefix, "--dbname", self.dbname,
             "--out-dir", str(self.out_dir), "--metrics-port", str(DRIFT_PORT),
             "--grace-min", str(GRACE_MIN)],
            self.work / "drift.log",
        )  # fmt: skip

    def _start_services(self) -> None:
        super()._start_services()
        self.spawn("drift")
        time.sleep(5)
        self._check_alive("at start")

    def monitor_caught_up(self, cap_s: float = 900.0) -> dict[str, Any]:
        """Until the monitor has consumed every committed record of both topics.

        It commits no offsets, so lag is not available: its own `records_in_total` is compared with
        the committed record count of each topic (control records excluded)."""
        want = sum(
            scratch.count_committed(f"{self.prefix}{t}", BROKERS)
            for t in ("tx.features", "tx.scores")
        )
        t0 = time.monotonic()
        got = 0.0
        while time.monotonic() - t0 < cap_s:
            self.supervise()
            try:
                text = (
                    urllib.request.urlopen(
                        f"http://{chaos_session.METRICS_ADDR}:{DRIFT_PORT}/metrics", timeout=3
                    )
                    .read()
                    .decode()
                )
                got = reconcile.parse_prometheus(text, ["records_in_total"]).get(
                    "records_in_total", 0.0
                )
            except Exception:  # noqa: BLE001
                pass
            if got >= want:
                return {"records": int(got), "committed_records": want,
                        "seconds": round(time.monotonic() - t0, 1)}  # fmt: skip
            time.sleep(2)
        raise TimeoutError(f"the drift monitor read {got:.0f} of {want} records in {cap_s:.0f} s")

    def save_alerts(self, directory: Path) -> dict[str, Any]:
        """Keep the run's alert rows (no label: a label is never in the pipeline) in `directory`,
        for the offline join to labels after the run, when the scratch database is gone:
        `alerts.parquet` (tx_id, bank_id, event_ts_ms, score, threshold, model_version) and the
        thresholds the alert service used."""
        import pyarrow as pa
        import pyarrow.parquet as pq

        directory.mkdir(parents=True, exist_ok=True)
        with self.pool.connection() as c:
            rows = c.execute(
                "SELECT tx_id, bank_id, event_ts_ms, score, threshold, model_version "
                "FROM alerts ORDER BY tx_id"
            ).fetchall()
            thr = c.execute(
                "SELECT bank_id, threshold_version, model_version, threshold FROM bank_thresholds "
                "ORDER BY bank_id"
            ).fetchall()
        cols = ("tx_id", "bank_id", "event_ts_ms", "score", "threshold", "model_version")
        table = pa.table({k: [r[i] for r in rows] for i, k in enumerate(cols)})
        pq.write_table(table, directory / "alerts.parquet", compression="zstd")
        thresholds = [
            {"bank": b, "threshold_version": tv, "model_version": mv, "threshold": float(v)}
            for b, tv, mv, v in thr
        ]
        (directory / "thresholds.json").write_text(json.dumps(thresholds, indent=2) + "\n")
        return {"alerts": len(rows), "directory": str(directory.relative_to(ROOT)),
                "thresholds": thresholds}  # fmt: skip

    def stop_monitor(self) -> None:
        """SIGUSR1: the topics are final and the monitor has read them to the end (`monitor_caught_up`
        said so). It writes the days still open with `end_of_input`: a day before the day of the
        last record is complete, the last one is not."""
        self.kill("drift", signal.SIGUSR1)


def clear_day_files(directory: Path) -> int:
    """Remove the day files of an earlier run (only `YYYY-MM-DD.json`): one run, one set of days."""
    n = 0
    if directory.is_dir():
        for f in directory.iterdir():
            if DAY_FILE.match(f.name):
                f.unlink()
                n += 1
    return n


def read_days(directory: Path) -> list[dict[str, Any]]:
    return [json.loads(f.read_text()) for f in sorted(directory.glob("????-??-??.json"))]


def rule_of(reason: str) -> str:
    """Which of the two rules a reason text came from."""
    if reason.startswith("score_psi"):
        return "score_psi"
    if "features with PSI" in reason:
        return "features_over_act"
    raise ValueError(f"not a drift rule: {reason!r}")


def summarize_false_alarm(days: list[dict[str, Any]], judge_from: str) -> dict[str, Any]:
    """The false-alarm check from the day files. Every number is read from them.

    `judged` = in the test period (`judge_from` on), the day is complete, and the monitor judged the
    bank-day (>= 10,000 records in both topics). The check PASSES only if there is at least one judged
    bank-day and neither of the two rules fired on any of them.
    """
    rows: list[dict[str, Any]] = []
    for d in days:
        for bank, r in d["banks"].items():
            fpsi = r.get("feature_psi") or {}
            rows.append({
                "day": d["day"], "bank": bank, "complete": d["complete"],
                "monitor_judged": r["judged"],
                "judged": d["day"] >= judge_from and d["complete"] and r["judged"],
                "rows_scores": r["rows_scores"], "score_psi": r.get("score_psi"),
                "max_retained_feature_psi": max(fpsi.values()) if fpsi else None,
                "top_retained_feature": r["top_features"][0] if r.get("top_features") else None,
                "retained_features_over_watch": r.get("features_over_watch"),
                "retained_features_over_act": r.get("features_over_act"),
                "max_excluded_feature_psi": max(r["feature_psi_excluded"].values())
                if r.get("feature_psi_excluded") else None,
                "alerts": r["alerts"], "alerts_per_1k": r["alerts_per_1k"],
                "alerts_per_1k_baseline": r["alerts_per_1k_baseline"],
                "alerts_rate_ratio": r["alerts_rate_ratio"],
                "alerts_rate_outside_band": r.get("alerts_rate_outside_band"),
                "alert_reasons": r["alert_reasons"],
            })  # fmt: skip
    judged = [r for r in rows if r["judged"]]

    def top(key: str, pool: list[dict[str, Any]]) -> dict[str, Any] | None:
        vals = [r for r in pool if r[key] is not None]
        return max(vals, key=lambda r: r[key]) if vals else None

    fired = [(r["day"], r["bank"], r["alert_reasons"]) for r in judged if r["alert_reasons"]]
    by_rule: dict[str, int] = {"score_psi": 0, "features_over_act": 0}
    for _, _, reasons in fired:
        for rule in {rule_of(x) for x in reasons}:
            by_rule[rule] += 1
    monitor_judged = [r for r in rows if r["monitor_judged"] and r["complete"]]
    return {
        "judged_from": judge_from,
        "bank_days": rows,
        "judged_bank_days": len(judged),
        "max_score_psi_judged": top("score_psi", judged),
        "max_retained_feature_psi_judged": top("max_retained_feature_psi", judged),
        "max_excluded_feature_psi_judged": top("max_excluded_feature_psi", judged),
        "max_score_psi_all_complete_judged_by_monitor": top("score_psi", monitor_judged),
        "max_retained_feature_psi_all_complete_judged_by_monitor": top(
            "max_retained_feature_psi", monitor_judged
        ),
        "drift_alerts_on_judged_bank_days": fired,
        "judged_bank_days_firing_by_rule": by_rule,
        "passed": bool(judged) and not fired,
        "thresholds": {
            "watch": core.WATCH,
            "act": core.ACT,
            "alerts_rate_reference_band": core.ALERTS_BAND,  # not a rule (D86 update 2)
            "features_over_act": core.FEATURES_OVER_ACT,
            "min_records": core.MIN_RECORDS,
        },  # fmt: skip
    }


def is_amount_feature(name: str) -> bool:
    """A feature whose value is an amount: the transaction's own (`amount` in the name) or a window
    sum of USD cents (`usd_cents`). Counts, ratios, shares and hold times are not (a x3 amount scale
    leaves them as they were, by construction of the shift)."""
    return "amount" in name or "usd_cents" in name


def detection(days: list[dict[str, Any]], shift_day: str, shifted_bank: str) -> dict[str, Any]:
    """First day with a drift alert on or after the shift, its delay in days, which features crossed.

    `shifted_bank` is the bank the shift changed ("B"): the features that crossed 0.25 on that bank
    at the first alert day are listed in full, and how many of them are amount features. Every bank
    is listed in `per_bank_day` for every day on or after the shift.
    """
    fired = [d for d in days if d["drift_alert"]["fired"] and d["day"] >= shift_day]
    first = fired[0] if fired else None
    delay = None
    if first:
        delay = (date.fromisoformat(first["day"]) - date.fromisoformat(shift_day)).days
    at_first: list[Any] = []
    if first:
        for bank, r in first["banks"].items():
            over = sorted(
                ((n, v) for n, v in (r.get("feature_psi") or {}).items() if v > core.ACT),
                key=lambda kv: -kv[1],
            )
            at_first.append({
                "bank": bank, "score_psi": r.get("score_psi"), "reasons": r["alert_reasons"],
                "features_over_act": [{"feature": n, "psi": v, "amount_feature": is_amount_feature(n)} for n, v in over],
                "amount_features_over_act": sum(is_amount_feature(n) for n, _ in over),
                "top": r.get("top_features", [])[:5],
            })  # fmt: skip
    per_bank_day = [
        {
            "day": d["day"], "bank": bank, "complete": d["complete"], "judged": r["judged"],
            "rows_scores": r["rows_scores"], "score_psi": r.get("score_psi"),
            "retained_features_over_act": r.get("features_over_act"),
            "alerts": r["alerts"], "alerts_per_1k": r["alerts_per_1k"],
            "alerts_per_1k_baseline": r["alerts_per_1k_baseline"],
            "alert_reasons": r["alert_reasons"],
        }
        for d in days if d["day"] >= shift_day for bank, r in d["banks"].items()
    ]  # fmt: skip
    return {
        "shift_day": shift_day,
        "shifted_bank": shifted_bank,
        "first_alert_day": first["day"] if first else None,
        "detection_delay_days": delay,
        "at_first_alert": at_first,
        "alert_days": [d["day"] for d in fired],
        "per_bank_day": per_bank_day,
    }


def day_table(days: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """Every bank-day of the run, as the monitor judged it."""
    return [
        {
            "day": d["day"], "bank": bank, "complete": d["complete"], "judged": r["judged"],
            "rows_scores": r["rows_scores"], "score_psi": r.get("score_psi"),
            "retained_features_over_act": r.get("features_over_act"),
            "alerts": r["alerts"], "alerts_per_1k": r["alerts_per_1k"],
            "alert_reasons": r["alert_reasons"],
        }
        for d in days for bank, r in d["banks"].items()
    ]  # fmt: skip


def shift_tag(shift: str) -> str:
    """`f3`, `f10`, `f30`: the factor of a shift spec, for the file and folder names of its run."""
    m = re.search(r"factor=([0-9.]+)", shift)
    if not m:
        raise SystemExit("--shift needs factor=")
    return "f" + m.group(1)


def run(
    phase: str, shift: str | None, out_dir: Path, slice_days: tuple[str, str], speedup: int
) -> dict[str, Any]:
    from batch.spark import common

    common.require_data_root()
    problems = chaos_session.preflight()
    if problems:
        raise SystemExit("\n".join(problems))
    version = chaos_session.pinned_model_version()
    removed = clear_day_files(out_dir)
    run_name = f"drift_{phase}" if not shift else f"drift_shift_{shift_tag(shift)}"
    session = DriftSession(
        f"d{int(time.time()) % 100000}", ROOT / "var" / "chaos" / run_name, version,
        out_dir=out_dir, slice_days=slice_days, speedup=speedup,
    )  # fmt: skip
    if shift:
        session.replayer_args = ["--shift", shift]
    with session.open():
        session.start_replay()
        replay = session.wait_replay()
        drain = session.finish()
        caught = session.monitor_caught_up()
        session.stop_monitor()
        evidence = session.counts()  # alerts, cases, case_jobs, audit_log rows
        saved = session.save_alerts(ROOT / "var" / "chaos" / run_name)
    days = read_days(out_dir)
    doc: dict[str, Any] = {
        "phase": phase, "dataset": chaos_session.DS, "slice": list(slice_days), "speedup": speedup,
        "model_version": version, "shift": shift, "day_files_removed_before": removed,
        "days_written": [d["day"] for d in days], "days_complete": [d["day"] for d in days if d["complete"]],
        "replay": replay, "drain": drain, "monitor": caught, "pipeline": evidence,
        "saved_alerts": saved,
        "day_files": {
            "grace_min": GRACE_MIN,
            "late_after_close_total": max((d["late_after_close_so_far"] for d in days), default=None),
            "max_lateness_ms": {t: max(d["max_lateness_ms_so_far"][t] for d in days) for t in ("features", "scores")} if days else None,
            "no_record_dropped": all(d["late_after_close_so_far"] == 0 for d in days),
        },
        "baseline": days[0]["baseline"] if days else None,
        "monitor_config": {k: v for k, v in days[0]["config"].items() if k != "excluded_from_rules"} if days else None,
        "excluded_from_rules": days[0]["config"]["excluded_from_rules"] if days else None,
        **common.provenance(),
    }  # fmt: skip
    if phase == "false-alarm":
        doc["result"] = summarize_false_alarm(days, JUDGE_FROM)
        target = ROOT / "results" / "M08" / "drift_false_alarm.json"
    else:
        doc["result"] = detection(days, parse_shift_day(shift or ""), parse_shift_bank(shift or ""))
        doc["day_table"] = day_table(days)
        target = ROOT / "results" / "M08" / f"drift_shift_run_{shift_tag(shift or '')}.json"
    target.write_text(json.dumps(doc, indent=2, default=str) + "\n")
    doc["written"] = str(target)
    return doc


def parse_shift_bank(shift: str) -> str:
    m = re.search(r"bank=(?:bank_)?([ab])\b", shift, re.IGNORECASE)
    if not m:
        raise SystemExit("--shift needs bank=bank_a|bank_b")
    return m.group(1).upper()


def parse_shift_day(shift: str) -> str:
    m = re.search(r"from_day=(\d{4}-\d{2}-\d{2})", shift)
    if not m:
        raise SystemExit("--shift needs from_day=YYYY-MM-DD")
    return m.group(1)


def sweep_entry(shift_run: dict[str, Any], days: list[dict[str, Any]]) -> dict[str, Any]:
    """One factor of the magnitude sweep, from its day files (every number is read from them).

    For each complete, judged bank-day from the shift day on: the retained features above 0.25 with
    their PSI, the amount-valued retained features (all of them, crossed or not), the score PSI,
    which of the two rules fired, and whether the day's score rows are complete against its
    feature rows. The detection delay is the first day with a drift alert minus the shift day.
    """
    result = shift_run["result"]
    shift_day, shifted_bank = result["shift_day"], result["shifted_bank"]
    rows: list[dict[str, Any]] = []
    for d in days:
        if d["day"] < shift_day:
            continue
        for bank, r in d["banks"].items():
            if not (d["complete"] and r["judged"]):
                continue
            fpsi = r["feature_psi"]
            crossed = sorted(
                ((n, v) for n, v in fpsi.items() if v > core.ACT), key=lambda kv: -kv[1]
            )
            rows.append({
                "day": d["day"], "bank": bank, "shifted": bank == shifted_bank,
                "rows_features": r["rows_features"], "rows_scores": r["rows_scores"],
                "scores_over_features": r["rows_scores"] / r["rows_features"] if r["rows_features"] else None,
                "score_psi": r["score_psi"],
                "retained_features_over_act": [{"feature": n, "psi": v, "amount_feature": is_amount_feature(n)} for n, v in crossed],
                "amount_features_psi": {n: v for n, v in sorted(fpsi.items(), key=lambda kv: -kv[1]) if is_amount_feature(n)},
                "rule_score_psi_fires": r["score_psi"] > core.ACT,
                "rule_3_features_fires": r["features_over_act"] >= core.FEATURES_OVER_ACT,
                "alert_reasons": r["alert_reasons"],
            })  # fmt: skip
    return {
        "shift": shift_run["shift"],
        "detection_delay_days": result["detection_delay_days"],
        "first_alert_day": result["first_alert_day"],
        "alert_days": result["alert_days"],
        "any_rule_fired": bool(result["alert_days"]),
        "bank_days": rows,
        "max_lateness_ms_over_the_run": {
            t: max(d["max_lateness_ms_so_far"][t] for d in days) for t in ("features", "scores")
        } if days and "max_lateness_ms_so_far" in days[0] else None,
        "late_after_close_total": max((d.get("late_after_close_so_far", 0) for d in days), default=None),
    }  # fmt: skip


def report() -> int:
    """`results/M08/drift_experiment.json`: the false-alarm check and the magnitude sweep, from the
    run files `drift_false_alarm.json` and `drift_shift_run_f<factor>.json` and their day files.
    Precision, recall and recovery are not part of it (see `not_measured`)."""
    base = ROOT / "results" / "M08"
    from batch.spark import common

    runs: dict[str, dict[str, Any]] = {}
    for f in sorted(
        base.glob("drift_shift_run_f*.json"), key=lambda f: float(f.stem.split("_f")[-1])
    ):
        run_doc = json.loads(f.read_text())
        tag = shift_tag(run_doc["shift"])
        runs[tag] = sweep_entry(run_doc, read_days(DRIFT_DIR / f"shift_{tag}"))
    fa_file = base / "drift_false_alarm.json"
    false_alarm = json.loads(fa_file.read_text()) if fa_file.is_file() else None
    doc: dict[str, Any] = {
        "what_it_is": "a SYNTHETIC shift (the replayer multiplies one bank's amounts from one day "
        "on; labels unchanged), swept over its size. It tests the monitor, not real-world drift. "
        "Threshold 0.25 and the two rules (score PSI > 0.25; >= 3 retained features > 0.25) are "
        "the same in every run.",
        "false_alarm": None if false_alarm is None else {
            k: false_alarm["result"][k] for k in (
                "judged_bank_days", "max_score_psi_judged", "max_retained_feature_psi_judged",
                "judged_bank_days_firing_by_rule", "passed",
            )
        },
        "sweep": runs,
        "not_measured": "precision and recall, and recovery through the nightly retrain and gate: "
        "TBD (not measured). Recovery is not measurable on the 10-day HI-Small slice: with the "
        "2-day label delay only the nights of 09-11 and 09-12 could hold a shifted day, the data "
        "ends on 09-10, and the promotion gate's set predates the shift (D29).",
        **common.provenance(),
    }  # fmt: skip
    (base / "drift_experiment.json").write_text(json.dumps(doc, indent=2, default=str) + "\n")
    print(json.dumps({"written": "results/M08/drift_experiment.json", "factors": list(runs)}))
    return 0


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    p.add_argument("phase", choices=["false-alarm", "shift", "report"])
    p.add_argument("--shift", help="replayer --shift spec (phase shift)")
    p.add_argument("--speedup", type=int, default=SPEEDUP)
    p.add_argument("--from", dest="frm", default=SLICE[0])
    p.add_argument("--to", default=SLICE[1])
    args = p.parse_args(argv)
    if args.phase == "report":
        return report()
    if args.phase == "shift" and not args.shift:
        p.error("phase shift needs --shift")
    out_dir = (
        DRIFT_DIR if args.phase == "false-alarm" else DRIFT_DIR / f"shift_{shift_tag(args.shift)}"
    )
    doc = run(args.phase, args.shift, out_dir, (args.frm, args.to), args.speedup)
    print(json.dumps({k: doc[k] for k in ("phase", "days_complete", "written")}))
    return 0


if __name__ == "__main__":
    sys.exit(main())
