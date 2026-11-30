"""The promotion gate (M07 §3).

    uv run python -m ml.promote --ds hi_small --run-dir results/M07/hi_small/retrain/<build_id> \
        [--db aml_m07_hi_small] [--dry-run | --move-held]

The challenger takes the serving alias only if ALL five hold against the model that serves now:

1. PR-AUC on the gate set (the M1 validation split), MEAN over five seeds, >= champion's - 0.002;
2. F1 on the gate set at the current bank thresholds, MEAN over the seeds, >= champion's - 0.005;
3. spec_version and fx_version equal the serving ones;
4. inference time for 10,000 rows <= 1.5 x champion's (medians of alternating repeats);
5. no NaN or infinite prediction on the gate set.

Rule 2 (D73): one seed's result moves by more than these tolerances, so the challenger is trained
five times on the same rows, seeds fixed (the champion's and the next four). The champion's seed is
the model that is registered and would serve, never the best of the five; its own margins are
recorded beside the means. The champion is a single model, so its own seed luck stays in every
margin. A run without exactly those five members gets no verdict.

Checks 1 and 2 allow a challenger to be slightly worse, so passing means "not worse beyond the
tolerance", never "better". The gate set holds no row of any M07 training set (D70) and the
challenger has no early stopping (D71). Otherwise the champion stays, and the reasons are written
as MLflow tags and into `gate.json`.

A promotion moves only `champion`, the alias the scorer follows. It changes no threshold: those are
proposed and approved by people (loop 4), and the scorer should not swap before they are.

One verdict: check 4 is a timing, so rerunning a gate until it passes would loosen it. A version
with a verdict is not gated again, and neither is another version trained on the same rows against
the same champion under the same gate rule. A preview (`--dry-run`) leaves no verdict; every
preview is kept.

While the scorer's swap guard (the `TODO(human)` of D60) is unwritten, a pass is recorded but
HELD: moving the alias then would stop a running alert service (D59). `--move-held` moves it later
from the recorded verdict, without evaluating again.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import math
import os
import statistics
import sys
import tempfile
import time
from collections.abc import Callable, Mapping, Sequence
from dataclasses import asdict, dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import numpy as np
import xgboost as xgb
import yaml
from sklearn.metrics import average_precision_score

from batch.spark import common
from ml import data, metrics, registry

GATE_RULE = "2"  # D73. A verdict with no gate_rule tag was given under rule 1 (one seed)
SEED_MEMBERS = 5
PR_AUC_TOLERANCE = 0.002
F1_TOLERANCE = 0.005
TIME_FACTOR = 1.5
TIMING_ROWS = 10_000
TIMING_REPEATS = 7
_SLACK = 1e-12  # float noise at an exact tolerance edge, nothing more
SERVICE_FILE = Path(__file__).resolve().parents[1] / "services" / "scorer" / "service.py"
SWAP_GUARD_MARKER = "TODO(human) [M07, D60]"


@dataclass(frozen=True)
class GateEval:
    pr_auc: float | None  # None: not computable (a non-finite score)
    f1: float | None
    spec_version: int
    fx_version: int
    infer_seconds: float
    finite: bool


@dataclass(frozen=True)
class Check:
    name: str
    passed: bool
    champion: Any
    challenger: Any
    limit: str
    reason: str  # empty when it passed


@dataclass(frozen=True)
class Decision:
    checks: tuple[Check, ...]

    @property
    def promote(self) -> bool:
        return bool(self.checks) and all(c.passed for c in self.checks)

    @property
    def reasons(self) -> list[str]:
        return [c.reason for c in self.checks if not c.passed]


def _missing(value: float | None) -> bool:
    return value is None or math.isnan(value)


def _floor_check(
    name: str, label: str, champion: float | None, challenger: float | None, tolerance: float
) -> Check:
    limit = f">= champion - {tolerance}"
    if _missing(champion) or _missing(challenger):
        reason = f"{label} could not be computed (champion {champion}, challenger {challenger})"
        return Check(name, False, champion, challenger, limit, reason)
    ok = challenger >= champion - tolerance - _SLACK
    reason = ""
    if not ok:
        reason = f"{label} {challenger:.6f} is below the champion's {champion:.6f} - {tolerance}"
    return Check(name, ok, champion, challenger, limit, reason)


def decide(champion: GateEval, challenger: GateEval, *, of: str = "mean ") -> Decision:
    """`challenger` is the seed average; `of=""` words the reasons for a single model."""
    checks = [
        _floor_check("pr_auc", f"{of}PR-AUC", champion.pr_auc, challenger.pr_auc, PR_AUC_TOLERANCE),
        _floor_check(
            "f1_at_bank_thresholds",
            f"{of}F1 at the bank thresholds",
            champion.f1,
            challenger.f1,
            F1_TOLERANCE,
        ),  # fmt: skip
    ]
    want = {"spec_version": champion.spec_version, "fx_version": champion.fx_version}
    got = {"spec_version": challenger.spec_version, "fx_version": challenger.fx_version}
    differing = [f"{k} {got[k]} != serving {want[k]}" for k in want if got[k] != want[k]]
    checks.append(
        Check("versions", not differing, want, got, "equal to serving", "; ".join(differing))
    )
    ceiling = TIME_FACTOR * champion.infer_seconds
    fast = challenger.infer_seconds <= ceiling + _SLACK
    checks.append(
        Check(
            "inference_time", fast, champion.infer_seconds, challenger.infer_seconds,
            f"<= {TIME_FACTOR} x champion",
            "" if fast else f"inference {challenger.infer_seconds:.4f} s for {TIMING_ROWS} rows "
            f"is over {TIME_FACTOR} x the champion's {champion.infer_seconds:.4f} s",
        )
    )  # fmt: skip
    nan_reason = "" if challenger.finite else "NaN or infinite predictions on the gate set"
    checks.append(
        Check(
            "finite_scores", challenger.finite, champion.finite, challenger.finite,
            "no NaN or inf", nan_reason,
        )
    )  # fmt: skip
    return Decision(tuple(checks))


# --- the five seeds of a challenger (D73) ---------------------------------------------------------


def gate_seeds(recipe_seed: int) -> tuple[int, ...]:
    return tuple(recipe_seed + i for i in range(SEED_MEMBERS))


def seed_members(record: Mapping[str, Any], *, recipe_seed: int) -> list[dict[str, Any]]:
    """The members a run's train.json records, if they are exactly the rule's; else a refusal."""
    block = record.get("gate_seeds")
    if not block:
        raise RuntimeError("train.json records no seed members: no verdict from one seed (D73)")
    members = list(block["members"])
    want = list(gate_seeds(recipe_seed))
    got = [int(m["seed"]) for m in members]
    if got != want:
        raise RuntimeError(f"the run's seeds are {got}, the rule needs {want}")
    if int(block["registered_seed"]) != recipe_seed:
        raise RuntimeError(f"the registered model must be the champion's seed, {recipe_seed}")
    for member in members:
        if (member["seed"] == recipe_seed) != (member.get("artifact") is None):
            raise RuntimeError(f"seed {member['seed']}: only the registered model has no file")
        if member.get("artifact") and not member.get("sha256"):
            raise RuntimeError(f"seed {member['seed']}: no sha256 for its file")
    return members


def check_member_file(path: Path, sha256: str) -> None:
    if hashlib.sha256(path.read_bytes()).hexdigest() != sha256:
        raise RuntimeError(f"{path.name}: sha256 differs from the one the run recorded")


def check_members_differ(scores: Sequence[np.ndarray]) -> None:
    if len({np.asarray(s).tobytes() for s in scores}) != len(scores):
        raise RuntimeError("two members give identical scores: the seed did not vary")


def average_seeds(members: Sequence[GateEval], *, infer_seconds: float) -> GateEval:
    """The challenger the checks see: mean metrics, finite only if every member is, and the
    registered model's inference time."""
    if len(members) != SEED_MEMBERS:
        raise RuntimeError(f"the rule averages {SEED_MEMBERS} seeds, got {len(members)}")
    versions = {(m.spec_version, m.fx_version) for m in members}
    if len(versions) != 1:
        raise RuntimeError(f"the members have different (spec, fx) versions: {sorted(versions)}")
    ((spec_version, fx_version),) = versions

    def mean(name: str) -> float | None:
        values = [getattr(m, name) for m in members]
        return None if any(_missing(v) for v in values) else statistics.fmean(values)

    return GateEval(
        pr_auc=mean("pr_auc"),
        f1=mean("f1"),
        spec_version=spec_version,
        fx_version=fx_version,
        infer_seconds=infer_seconds,
        finite=all(m.finite for m in members),
    )


# --- evaluating one model -------------------------------------------------------------------------


def predict(booster: Any, best_iteration: int, x: np.ndarray) -> np.ndarray:
    """As the scorer predicts: trees 0..best_iteration."""
    return np.asarray(
        booster.inplace_predict(
            x, iteration_range=(0, best_iteration + 1), missing=np.nan, validate_features=False
        )
    )


def f1_at(
    y: np.ndarray, scores: np.ndarray, bank: np.ndarray, by_bank: Mapping[str, float]
) -> float:
    """F1 over all rows, each alerted at its own bank's threshold."""
    missing = sorted(set(np.unique(bank).tolist()) - set(by_bank))
    if missing:
        raise KeyError(f"no threshold for bank(s) {missing}")
    limit = np.array([by_bank[b] for b in bank.tolist()])
    tp, fp, fn, _ = metrics.confusion(y, scores >= limit)
    return metrics.prf1(tp, fp, fn)[2]


def evaluate(
    booster: Any,
    best_iteration: int,
    x: np.ndarray,
    y: np.ndarray,
    bank: np.ndarray,
    by_bank: Mapping[str, float],
    *,
    spec_version: int,
    fx_version: int,
    infer_seconds: float,
    scores: np.ndarray | None = None,
) -> GateEval:
    scores = predict(booster, best_iteration, x) if scores is None else scores
    finite = bool(np.isfinite(scores).all())
    return GateEval(
        pr_auc=float(average_precision_score(y, scores)) if finite else None,
        f1=f1_at(y, scores, np.asarray(bank), by_bank) if finite else None,
        spec_version=spec_version,
        fx_version=fx_version,
        infer_seconds=infer_seconds,
        finite=finite,
    )


@dataclass(frozen=True)
class Timings:
    champion: list[float]
    challenger: list[float]

    @property
    def champion_median(self) -> float:
        return statistics.median(self.champion)

    @property
    def challenger_median(self) -> float:
        return statistics.median(self.challenger)


def time_pair(
    champion: Callable[[], Any],
    challenger: Callable[[], Any],
    *,
    repeats: int = TIMING_REPEATS,
    clock: Callable[[], float] = time.perf_counter,
) -> Timings:
    """Time the two alternately (the order flips every round), after one warm-up of each, so a
    busy moment on the machine does not fall on one model only."""
    runs = {"champion": champion, "challenger": challenger}
    for fn in runs.values():
        fn()
    seconds: dict[str, list[float]] = {name: [] for name in runs}
    for i in range(repeats):
        order = ("champion", "challenger") if i % 2 == 0 else ("challenger", "champion")
        for name in order:
            start = clock()
            runs[name]()
            seconds[name].append(clock() - start)
    return Timings(seconds["champion"], seconds["challenger"])


# --- thresholds -----------------------------------------------------------------------------------


def thresholds_from_yaml(path: Path, champion_version: str) -> dict[str, float]:
    """The seeded F1-optimal thresholds: only while the model they were tuned for still serves."""
    doc = yaml.safe_load(path.read_text())
    tuned_for = str(doc["meta"]["model_version"])
    if tuned_for != str(champion_version):
        raise RuntimeError(
            f"{path.name} was tuned for model {tuned_for}, but version {champion_version} serves: "
            "pass --db to use the bank_thresholds rows"
        )
    return {bank: float(cfg["f1_optimal"]["threshold"]) for bank, cfg in doc["banks"].items()}


def thresholds_from_db(dbname: str, champion_version: str) -> dict[str, float]:
    from services.common import db, thresholds

    pool = db.service_pool(dbname=dbname, max_size=1)
    try:
        current = thresholds.load(pool)
    finally:
        pool.close()
    if not current:
        raise RuntimeError(f"{dbname}: bank_thresholds is empty")
    wrong = {b: t.model_version for b, t in current.items() if t.model_version != champion_version}
    if wrong:
        raise RuntimeError(
            f"{dbname}: current thresholds {wrong} are not for the serving model {champion_version}"
        )
    return {bank: t.value for bank, t in current.items()}


# --- one verdict, and applying it -----------------------------------------------------------------


def swap_guard_written(service_file: Path = SERVICE_FILE) -> bool:
    return SWAP_GUARD_MARKER not in service_file.read_text()


def refuse_a_second_verdict(
    client: Any, version: str, content_sha256: str, champion_version: str
) -> None:
    mine = client.get_model_version(registry.MODEL_NAME, version).tags
    if mine.get("gate"):
        raise RuntimeError(f"version {version} already has a verdict: {mine['gate']}")
    for other in client.search_model_versions(f"name='{registry.MODEL_NAME}'"):
        tags = other.tags
        if (
            str(other.version) != str(version)
            and tags.get("gate")
            and tags.get("content_sha256") == content_sha256
            and tags.get("gate_champion") == str(champion_version)
            and tags.get("gate_rule", "1") == GATE_RULE
        ):
            raise RuntimeError(
                f"version {other.version} was trained on the same rows and already has a verdict "
                f"against version {champion_version}: {tags['gate']}"
            )


def gate_path(run_dir: Path, *, dry_run: bool, stamp: str) -> Path:
    if dry_run:
        return run_dir / f"gate_dry_run_{stamp}.json"
    path = run_dir / "gate.json"
    if path.exists():
        raise RuntimeError(f"{path} exists: a verdict's record (gate.json) is never overwritten")
    return path


def apply(
    client: Any,
    version: str,
    decision: Decision,
    *,
    champion_version: str,
    dry_run: bool,
    hold: bool,
) -> None:
    if dry_run:
        return
    name = registry.MODEL_NAME
    if not decision.promote:
        client.set_model_version_tag(name, version, "gate_reasons", " | ".join(decision.reasons))
    elif not hold:
        client.set_registered_model_alias(name, registry.SCORER_ALIAS, version)
    client.set_model_version_tag(name, version, "gate_champion", str(champion_version))
    client.set_model_version_tag(name, version, "gate_rule", GATE_RULE)
    client.set_model_version_tag(
        name, version, "gate", "passed" if decision.promote else "rejected"
    )


def move_held(
    client: Any, doc: dict[str, Any], *, serving: str, guard_written: bool
) -> dict[str, Any]:
    """Move the serving alias for a recorded, held pass. Nothing is evaluated again."""
    version = str(doc["challenger"]["model_version"])
    if not guard_written:
        raise RuntimeError("the scorer's swap guard is still unwritten")
    if not doc["promote"]:
        raise RuntimeError("this challenger did not pass the gate")
    if doc["serving_alias_moved"] or not doc["held"]:
        raise RuntimeError("the alias was already moved for this verdict")
    if str(serving) != str(doc["champion"]["model_version"]):
        raise RuntimeError(
            f"version {serving} is serving, but the verdict was against "
            f"{doc['champion']['model_version']}: it no longer applies"
        )
    verdict = client.get_model_version(registry.MODEL_NAME, version).tags.get("gate")
    if verdict != "passed":
        raise RuntimeError(f"the registry's verdict for version {version} is {verdict!r}")
    client.set_registered_model_alias(registry.MODEL_NAME, registry.SCORER_ALIAS, version)
    return {
        **doc,
        "held": False,
        "serving_alias_moved": True,
        "moved_at": datetime.now(UTC).isoformat(timespec="seconds"),
    }


# --- the run --------------------------------------------------------------------------------------


def run(ds: str, run_dir: Path, *, db: str | None = None, dry_run: bool = False) -> dict[str, Any]:
    import mlflow
    import mlflow.xgboost
    from mlflow import MlflowClient

    mlflow.set_tracking_uri(os.environ.get("MLFLOW_TRACKING_URI", "http://localhost:5001"))
    client = MlflowClient()
    names = data.feature_names()
    trained = json.loads((run_dir / "train.json").read_text())
    m02 = json.loads((common.ROOT / "results" / "M02" / ds / "train.json").read_text())

    def load(version: str) -> tuple[Any, int, int, int, str]:
        mv = client.get_model_version(registry.MODEL_NAME, version)
        params = client.get_run(mv.run_id).data.params
        booster = mlflow.xgboost.load_model(f"models:/{registry.MODEL_NAME}/{version}")
        if list(booster.feature_names) != names:
            raise RuntimeError(f"model v{version}: feature names differ from the spec")
        best = int(booster.best_iteration)
        return booster, best, int(params["spec_version"]), int(params["fx_version"]), mv.run_id

    recipe_seed = int(m02["selection"]["champion"]["seed"])
    members = seed_members(trained, recipe_seed=recipe_seed)  # before anything is evaluated
    champion_version = registry.serving_version(client)
    challenger_version = str(trained["selection"]["model_version"])
    if champion_version == challenger_version:
        raise RuntimeError(f"version {challenger_version} is already serving")
    out = gate_path(run_dir, dry_run=dry_run, stamp=datetime.now(UTC).strftime("%Y%m%dT%H%M%S%fZ"))
    if not dry_run:  # before anything is evaluated
        refuse_a_second_verdict(
            client, challenger_version, trained["build"]["content_sha256"], champion_version
        )
    c_booster, c_best, c_spec, c_fx, _ = load(champion_version)
    x_booster, x_best, x_spec, x_fx, x_run = load(challenger_version)
    if x_run != trained["selection"]["mlflow_run_id"]:
        raise RuntimeError(f"model v{challenger_version} is not the run recorded in train.json")

    if db:
        by_bank, source = thresholds_from_db(db, champion_version), f"bank_thresholds of {db}"
    else:
        path = common.ROOT / "config" / f"thresholds_{ds}.yaml"
        by_bank, source = thresholds_from_yaml(path, champion_version), f"config/{path.name}"

    boosters: dict[int, Any] = {recipe_seed: x_booster}
    with tempfile.TemporaryDirectory() as tmp:
        for member in members:
            if member["artifact"] is None:
                continue
            file = Path(
                mlflow.artifacts.download_artifacts(
                    run_id=x_run, artifact_path=member["artifact"], dst_path=tmp
                )
            )
            check_member_file(file, member["sha256"])
            booster = xgb.Booster(model_file=str(file))
            if list(booster.feature_names) != names or int(booster.best_iteration) != x_best:
                raise RuntimeError(f"seed {member['seed']}: other features or another tree count")
            boosters[member["seed"]] = booster

    gate = data.read_matrix(ds, "val")
    y, bank = gate.meta["y"].to_numpy(), gate.meta["bank"].to_numpy()
    c_scores = predict(c_booster, c_best, gate.x)
    seed_scores = {m["seed"]: predict(boosters[m["seed"]], x_best, gate.x) for m in members}
    check_members_differ(list(seed_scores.values()))
    x_scores = seed_scores[recipe_seed]  # the model that is registered and would serve
    # the M02 champion must still reproduce its recorded validation PR-AUC on today's features
    if champion_version == str(m02["selection"]["model_version"]):
        got = float(average_precision_score(y, c_scores))
        want = m02["selection"]["champion"]["val_pr_auc"]
        if abs(got - want) > 1e-9:
            raise RuntimeError(f"champion validation PR-AUC {got} != train.json {want}")

    head = gate.x[:TIMING_ROWS]
    timings = time_pair(
        lambda: predict(c_booster, c_best, head), lambda: predict(x_booster, x_best, head)
    )
    common_kw = {"x": gate.x, "y": y, "bank": bank, "by_bank": by_bank}
    champion = evaluate(
        c_booster, c_best, spec_version=c_spec, fx_version=c_fx,
        infer_seconds=timings.champion_median, scores=c_scores, **common_kw,
    )  # fmt: skip
    evals = {
        seed: evaluate(
            boosters[seed], x_best, spec_version=x_spec, fx_version=x_fx,
            infer_seconds=timings.challenger_median, scores=scores, **common_kw,
        )
        for seed, scores in seed_scores.items()
    }  # fmt: skip
    challenger = average_seeds(list(evals.values()), infer_seconds=timings.challenger_median)
    decision = decide(champion, challenger)
    alone = evals[recipe_seed]
    alone_checks = decide(champion, alone, of="").checks[:2]  # PR-AUC and F1
    held = decision.promote and not dry_run and not swap_guard_written()

    def margin(name: str, of: GateEval = challenger) -> float | None:
        a, b = getattr(champion, name), getattr(of, name)
        return None if a is None or b is None else b - a

    def spread(name: str) -> float | None:
        values = [getattr(e, name) for e in evals.values()]
        return None if any(_missing(v) for v in values) else statistics.stdev(values)

    doc = {
        **common.provenance(),
        "dataset": ds,
        "dry_run": dry_run,
        "config": {
            "gate_rule": {
                "version": GATE_RULE,
                "decision": "D73",
                "seeds": list(evals),
                "registered_seed": recipe_seed,
                "compared": "the challenger's mean over the seeds with the serving champion's "
                "own PR-AUC and F1",
            },
            "tolerances": {"pr_auc": PR_AUC_TOLERANCE, "f1": F1_TOLERANCE},
            "time_factor": TIME_FACTOR,
            "timing_rows": len(head),
            "timing_repeats": TIMING_REPEATS,
        },
        "gate_set": {"name": "M1 validation split", "rows": len(y), "positives": int(y.sum())},
        "thresholds": {"source": source, "by_bank": by_bank},
        "champion": {"model_version": champion_version, **asdict(champion)},
        "challenger": {
            "model_version": challenger_version,
            "build": trained["build"],
            "metrics_are": f"means over {len(evals)} seeds",
            **asdict(challenger),
        },
        "margins": {"pr_auc": margin("pr_auc"), "f1": margin("f1")},
        "seeds": [
            {
                "seed": seed,
                "registered": seed == recipe_seed,
                "pr_auc": e.pr_auc,
                "f1": e.f1,
                "finite": e.finite,
                "margin_pr_auc": margin("pr_auc", e),
                "margin_f1": margin("f1", e),
            }
            for seed, e in evals.items()
        ],
        "seed_std": {"pr_auc": spread("pr_auc"), "f1": spread("f1")},
        "registered_model_alone": {
            "seed": recipe_seed,
            "pr_auc": alone.pr_auc,
            "f1": alone.f1,
            "margins": {"pr_auc": margin("pr_auc", alone), "f1": margin("f1", alone)},
            "within_both_metric_tolerances": all(c.passed for c in alone_checks),
            "note": "recorded, not a check: the verdict is on the mean (D73)",
        },
        "score_difference": {
            "max_abs": float(np.max(np.abs(x_scores - c_scores))),
            "rows_that_differ": int(np.sum(x_scores != c_scores)),
        },
        "timing_seconds": {"champion": timings.champion, "challenger": timings.challenger},
        "checks": [asdict(c) for c in decision.checks],
        "promote": decision.promote,
        "reasons": decision.reasons,
        "held": held,
        "serving_alias_moved": False,
    }
    common.write_json(out, doc)  # the record exists before anything moves
    apply(
        client, challenger_version, decision,
        champion_version=champion_version, dry_run=dry_run, hold=held,
    )  # fmt: skip
    if decision.promote and not dry_run and not held:
        doc["serving_alias_moved"] = True
        common.write_json(out, doc)
    return doc


def run_move_held(run_dir: Path) -> dict[str, Any]:
    import mlflow
    from mlflow import MlflowClient

    mlflow.set_tracking_uri(os.environ.get("MLFLOW_TRACKING_URI", "http://localhost:5001"))
    client = MlflowClient()
    path = run_dir / "gate.json"
    doc = move_held(
        client, json.loads(path.read_text()),
        serving=registry.serving_version(client), guard_written=swap_guard_written(),
    )  # fmt: skip
    common.write_json(path, doc)
    return doc


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    p.add_argument("--ds", default="hi_small")
    p.add_argument("--run-dir", required=True, type=Path)
    p.add_argument("--db", help="read the current thresholds from this case database")
    mode = p.add_mutually_exclusive_group()
    mode.add_argument("--dry-run", action="store_true", help="decide and record; change nothing")
    mode.add_argument(
        "--move-held", action="store_true", help="move the alias for a recorded, held pass"
    )
    args = p.parse_args(argv)
    if args.move_held:
        doc = run_move_held(args.run_dir)
    else:
        doc = run(args.ds, args.run_dir, db=args.db, dry_run=args.dry_run)
    # notify: a log line (M07 §3). A rejection is a normal outcome, not a failure.
    print(
        json.dumps(
            {
                "event": "promoted"
                if doc["serving_alias_moved"]
                else ("held_until_swap_guard" if doc["held"] else "not_promoted"),
                "gate_passed": doc["promote"],
                "dry_run": doc["dry_run"],
                "champion": doc["champion"]["model_version"],
                "challenger": doc["challenger"]["model_version"],
                "reasons": doc["reasons"],
            }
        )
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())
