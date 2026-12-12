"""Re-score a model with a threshold chosen on VALIDATION and applied ONCE to test (P2-B00, B00.4).

Why: the V1 headline "7.1x the laundering caught, 97% fewer false positives" sets its threshold
on the test rows by matching the rules' alert count there, so test labels pick the operating
point. This tool removes that: the model's threshold is chosen on the validation split so that the
model raises as many alerts as the rules baseline raises on the same validation rows (the same
alert rate), and that single number is then applied to the test split, read once. Nothing on test
picks anything.

Selection rule (also written into the output):
  target = the rules' alert count on the validation rows (same rows, so the same alert rate).
  The threshold is the lowest score t such that the model's validation alerts (score >= t) do not
  exceed the target. Scores that tie are never split: if a tie group straddles the target, the
  whole group is left out, so the model's alert count can be below the target (`tie_limited`).

Parts:
  choose_threshold / apply_once / rescore   pure functions on arrays; tested on synthetic scores
  OnceReader                                the test split is read exactly once per invocation
  load_from_data / main                     the real run: needs the model file and the feature
                                            tables under data/. OWNER-ONLY: Claude Code does not
                                            run this and does not open data/. Not run on real data.

Real run (owner), after committing (the test gate refuses a dirty tree):

    uv run python -m tools.rescore_validation_threshold --ds hi_medium \\
        --model <path to the tuned model's booster file> --best-iteration 506 --final

It writes results/V2/b00/rescore.json and one line to results/V2/b00/test_access_log.txt, and
refuses to overwrite an existing rescore.json (a second look at test is a new decision).
"""

from __future__ import annotations

import argparse
import json
import subprocess
import sys
from collections.abc import Callable, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import numpy as np

ROOT = Path(__file__).resolve().parents[1]
OUT_DIR = ROOT / "results" / "V2" / "b00"
DAY_MS = 86_400_000

SELECTION_RULE = (
    "threshold chosen on the validation rows only: the lowest score t whose validation alerts "
    "(score >= t) do not exceed the rules baseline's validation alerts (same rows, so the same "
    "alert rate); tied scores are never split; applied once to the test rows"
)


class TestReadTwice(RuntimeError):
    """The test split was requested a second time in one invocation."""

    __test__ = False  # not a pytest class, despite the name


@dataclass(frozen=True)
class Scored:
    """One split: model scores, 0/1 labels, the rules baseline's 0/1 alerts, and optional UTC ms."""

    score: np.ndarray
    y: np.ndarray
    rules_alert: np.ndarray
    event_ts_ms: np.ndarray | None = None

    def __post_init__(self) -> None:
        n = len(self.score)
        if not (len(self.y) == len(self.rules_alert) == n):
            raise ValueError("score, y and rules_alert must have the same length")


class OnceReader:
    """Wraps the function that reads the test split; a second call raises."""

    def __init__(self, read: Callable[[], Scored]) -> None:
        self._read = read
        self.calls = 0

    def __call__(self) -> Scored:
        if self.calls:
            raise TestReadTwice("the test split was already read in this invocation")
        self.calls += 1
        return self._read()


# --- the pure part -------------------------------------------------------------------------


def choose_threshold(val: Scored) -> dict[str, Any]:
    """The validation threshold matching the rules' validation alert count, never exceeding it."""
    score = np.asarray(val.score, dtype=float)
    n = int(score.size)
    target = int(np.sum(np.asarray(val.rules_alert).astype(bool)))
    uniq = np.unique(score)[::-1]  # distinct scores, high to low
    cum = _cum(score, uniq)  # cum[j] = number of rows with score >= uniq[j]
    ok = np.nonzero(cum <= target)[0]
    if ok.size:
        j = int(ok[-1])  # the lowest distinct score still within the target
        threshold = float(uniq[j])
        alerts = int(cum[j])
    else:  # even the top tie group is above the target: no alert at all
        threshold = float(np.nextafter(uniq[0], np.inf)) if n else float("inf")
        alerts = 0
    y = np.asarray(val.y).astype(bool)
    flagged = score >= threshold
    return {
        "threshold": threshold,
        "validation_rows": n,
        "validation_positives": int(y.sum()),
        "rules_alerts": target,
        "rules_alert_rate": target / n if n else 0.0,
        "model_alerts": alerts,
        "model_alert_rate": alerts / n if n else 0.0,
        "tie_limited": alerts < target,
        "validation_tp": int(np.sum(flagged & y)),
        "validation_fp": int(np.sum(flagged & ~y)),
    }


def _cum(score: np.ndarray, uniq: np.ndarray) -> np.ndarray:
    """Count of scores >= each distinct value, by sorting (O(n log n)) for large splits."""
    srt = np.sort(score)
    return len(srt) - np.searchsorted(srt, uniq, side="left")


def _confusion(y: np.ndarray, alert: np.ndarray) -> dict[str, int]:
    y, alert = np.asarray(y).astype(bool), np.asarray(alert).astype(bool)
    return {
        "alerts": int(alert.sum()),
        "tp": int(np.sum(y & alert)),
        "fp": int(np.sum(~y & alert)),
        "fn": int(np.sum(y & ~alert)),
    }


def _side(y: np.ndarray, alert: np.ndarray) -> dict[str, Any]:
    c = _confusion(y, alert)
    p = int(np.asarray(y).astype(bool).sum())
    n = int(len(y))
    c.update(
        rows=n,
        positives=p,
        alert_rate=c["alerts"] / n if n else 0.0,
        precision=c["tp"] / c["alerts"] if c["alerts"] else 0.0,
        recall=c["tp"] / p if p else 0.0,
    )
    return c


def apply_once(
    read_test: Callable[[], Scored], threshold: float, tail_days: set[int] | None = None
) -> dict[str, Any]:
    """Apply a fixed threshold to the test split that `read_test` returns, reading it once."""
    reader = read_test if isinstance(read_test, OnceReader) else OnceReader(read_test)
    test = reader()
    flagged = np.asarray(test.score, dtype=float) >= threshold
    out: dict[str, Any] = {
        "all_test": {
            "model": _side(test.y, flagged),
            "rules": _side(test.y, test.rules_alert),
        },
        "test_reads": reader.calls,
    }
    if tail_days and test.event_ts_ms is not None:
        keep = ~np.isin(np.asarray(test.event_ts_ms) // DAY_MS, sorted(tail_days))
        out["without_tail"] = {
            "model": _side(np.asarray(test.y)[keep], flagged[keep]),
            "rules": _side(np.asarray(test.y)[keep], np.asarray(test.rules_alert)[keep]),
        }
    return out


def rescore(
    val: Scored,
    read_test: Callable[[], Scored],
    tail_days: set[int] | None = None,
) -> dict[str, Any]:
    """Choose on validation, then apply once to test. The test reader is not called before the
    threshold exists."""
    chosen = choose_threshold(val)
    applied = apply_once(read_test, chosen["threshold"], tail_days)
    m = applied["all_test"]["model"]
    log_line = (
        f"rescore threshold={chosen['threshold']:.6g} "
        f"validation_alert_rate={chosen['model_alert_rate']:.6g} "
        f"test_alert_rate={m['alert_rate']:.6g} tp={m['tp']} fp={m['fp']}"
    )
    return {
        "selection_rule": SELECTION_RULE,
        "threshold": chosen["threshold"],
        "validation": chosen,
        "test": applied,
        "alert_rate": m["alert_rate"],
        "tp": m["tp"],
        "fp": m["fp"],
        "log_line": log_line,
    }


# --- the real run (owner-only; reads data/) -----------------------------------------------


def _git(*args: str) -> str:
    try:
        return subprocess.run(
            ["git", *args], cwd=ROOT, capture_output=True, text=True, check=False
        ).stdout.strip()
    except OSError:
        return "unknown"


def load_from_data(
    ds: str, model: Path, best_iteration: int, out_dir: Path, final: bool
) -> tuple[Scored, OnceReader, set[int]]:
    """Score the validation rows now; return a reader that scores the test rows when called.

    Mirrors eval.model_eval.run_external (the same loaders, rules baseline and test gate), so
    the rows, the rules and the tail days are the project's. It reads data/, so Claude Code does
    not run it. The test reader goes through `open_test_gate`: it needs --final and a clean tree
    and logs the access.
    """
    import xgboost as xgb

    from batch.spark import common
    from eval import model_eval
    from ml import data, metrics, rules_baseline

    booster = xgb.Booster()
    booster.load_model(str(model))
    names = data.feature_names()
    rules = json.loads((ROOT / "results" / "M02" / ds / "rules.json").read_text())
    fits = rules_baseline.fits_from_json(rules["fits"])
    eda = json.loads((common.ROOT / "results" / "M01" / ds / "eda.json").read_text())
    tail_days = metrics.tail_day_numbers(eda)

    def _score(m: Any) -> np.ndarray:
        return booster.predict(
            xgb.DMatrix(m.x, feature_names=names), iteration_range=(0, best_iteration + 1)
        )

    val = data.read_matrix(
        ds,
        "val",
        extra_raw_columns=("amount_paid_usd_cents",),
        exact_columns=rules_baseline.RULE_FEATURES,
    )
    val_rules = rules_baseline.baseline_alert(
        fits,
        rules["baseline"],
        val.exact.assign(amount_paid_usd_cents=val.meta["amount_paid_usd_cents"]),
    )
    val_scored = Scored(
        score=_score(val),
        y=val.meta["y"].to_numpy(),
        rules_alert=np.asarray(val_rules, dtype=bool),
        event_ts_ms=val.meta["event_ts_ms"].to_numpy(),
    )

    def _read_test() -> Scored:
        model_eval.open_test_gate(
            final,
            ds,
            out_dir,
            reason="P2-B00 rescore: threshold fixed on validation, one read of the test split",
        )
        test = data.read_matrix(
            ds,
            "test",
            allow_test=True,
            extra_raw_columns=("amount_paid_usd_cents",),
            exact_columns=rules_baseline.RULE_FEATURES,
        )
        t_rules = rules_baseline.baseline_alert(
            fits,
            rules["baseline"],
            test.exact.assign(amount_paid_usd_cents=test.meta["amount_paid_usd_cents"]),
        )
        return Scored(
            score=_score(test),
            y=test.meta["y"].to_numpy(),
            rules_alert=np.asarray(t_rules, dtype=bool),
            event_ts_ms=test.meta["event_ts_ms"].to_numpy(),
        )

    return val_scored, OnceReader(_read_test), tail_days


def main(argv: Sequence[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    ap.add_argument("--ds", required=True, choices=["hi_small", "hi_medium", "hi_large"])
    ap.add_argument("--model", required=True, type=Path, help="XGBoost booster file")
    ap.add_argument("--best-iteration", required=True, type=int)
    ap.add_argument("--final", action="store_true", help="allow the one read of the test split")
    ap.add_argument("--out-dir", type=Path, default=OUT_DIR)
    args = ap.parse_args(argv)

    out_file = args.out_dir / "rescore.json"
    if out_file.exists():
        print(
            f"refusing: {out_file} exists; a second read of test is a new decision", file=sys.stderr
        )
        return 2
    args.out_dir.mkdir(parents=True, exist_ok=True)
    val, reader, tail_days = load_from_data(
        args.ds, args.model, args.best_iteration, args.out_dir, args.final
    )
    doc = rescore(val, reader, tail_days)
    doc.update(
        dataset=args.ds,
        model=str(args.model),
        best_iteration=args.best_iteration,
        git_sha=_git("rev-parse", "HEAD"),
        git_dirty=bool(_git("status", "--porcelain", "--untracked-files=no")),
        timestamp=datetime.now(UTC).isoformat(timespec="seconds"),
        script="tools/rescore_validation_threshold.py",
    )
    out_file.write_text(json.dumps(doc, indent=2) + "\n")
    print(doc["log_line"])
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
