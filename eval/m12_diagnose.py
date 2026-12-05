"""M12 diagnosis (after D92): why does the SageMaker model differ from the local champion?

    uv run python -m eval.m12_diagnose      # local and read-only; needs `make up` (MLflow) and docker

Compares, with no AWS write and no new job: the library versions each side ran; the job's own
description (a read of `describe-training-job`); the saved booster configuration of the local
champion (L), the SageMaker model (S) and a local re-run of the SageMaker script (L2); the data
schema each path feeds the DMatrix; and the first tree at which S and L differ. Writes
`results/M12/hi_medium/match_diagnosis.json`. No label, no HI-Medium test row, no HI-Large row.
"""

# ruff: noqa: E501
from __future__ import annotations

import json
import platform
import subprocess
import sys
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parents[1]
OUT = ROOT / "results" / "M12" / "hi_medium" / "match_diagnosis.json"
S_DIR = ROOT / "var" / "m12" / "model"
L2_DIR = Path(
    "/private/tmp/claude-501/-Users-shekar-code-stream-aml/a2fd98d3-954c-488b-a922-8398013be3ac"
    "/scratchpad/m12_local/model"
)
EXPORT = Path("/Volumes/Shekar_ssd/project_2/tmp/m12")
LINUX_DIR = L2_DIR.parent.parent / "m12_local" / "linux_fit" / "model"  # set by the local Linux fit
PROBE_FILE = ROOT / "eval" / "m12_rng_probe.py"

PROBE = (
    "import json,platform,numpy,pandas,pyarrow,sklearn,scipy,xgboost;"
    "print(json.dumps(dict(python=platform.python_version(),machine=platform.machine(),"
    "numpy=numpy.__version__,pandas=pandas.__version__,pyarrow=pyarrow.__version__,"
    "sklearn=sklearn.__version__,scipy=scipy.__version__,xgboost=xgboost.__version__,"
    "build_info=xgboost.build_info())))"
)


def local_versions() -> dict[str, Any]:
    import numpy
    import pandas
    import pyarrow
    import scipy
    import sklearn
    import xgboost

    return {
        "python": platform.python_version(),
        "machine": platform.machine(),
        "numpy": numpy.__version__,
        "pandas": pandas.__version__,
        "pyarrow": pyarrow.__version__,
        "sklearn": sklearn.__version__,
        "scipy": scipy.__version__,
        "xgboost": xgboost.__version__,
        "build_info": xgboost.build_info(),
    }


def image_versions() -> dict[str, Any]:
    """The libraries the job's command installs into the AWS image, run in that image (amd64).

    The job's CloudWatch streams were never written, so this reproduces the install rather than
    reading the job: pip resolves the same wheels on the same day, but it is not the job record.
    """
    from ops import sagemaker_job as sj

    cmd = f"python -m pip install -q xgboost=={sj.XGBOOST} pyarrow scikit-learn 2>/dev/null; python -c '{PROBE}'"
    run = subprocess.run(
        ["docker", "run", "--rm", "--platform", "linux/amd64", "--entrypoint", "/bin/bash",
         sj.IMAGE, "-c", cmd],
        capture_output=True, text=True, check=False,
    )  # fmt: skip
    lines = [ln for ln in run.stdout.splitlines() if ln.startswith("{")]
    return json.loads(lines[-1]) if lines else {"error": run.stderr[-500:]}


def probe_runs() -> dict[str, Any]:
    """Run eval/m12_rng_probe.py (synthetic data, 3 trees, 1 thread) on the Mac, in a Linux arm64
    container and in the AWS image (amd64), and compare tree structure, thresholds and leaves."""
    from ops import sagemaker_job as sj

    mount = f"{PROBE_FILE}:/p.py:ro"
    pip = "python -m pip install -q numpy xgboost==3.2.0 >/dev/null 2>&1; python /p.py"
    commands = {
        "mac": [sys.executable, str(PROBE_FILE)],
        "linux_arm64_python311": ["docker", "run", "--rm", "-v", mount, "python:3.11-slim", "bash", "-c", pip],
        "aws_image_amd64": ["docker", "run", "--rm", "--platform", "linux/amd64", "-v", mount,
                            "--entrypoint", "/bin/bash", sj.IMAGE, "-c", pip],
    }  # fmt: skip
    runs: dict[str, Any] = {}
    for name, cmd in commands.items():
        out = subprocess.run(cmd, capture_output=True, text=True, check=True).stdout
        runs[name] = json.loads(out.strip().splitlines()[-1])

    def compare(a: dict[str, Any], b: dict[str, Any]) -> dict[str, Any]:
        res = {}
        for setting, x in a["trees"].items():
            y = b["trees"][setting]
            same = x["structure"] == y["structure"] and x["thresholds"] == y["thresholds"]
            leaf = None
            if same:
                leaf = max(abs(p - q) for p, q in zip(x["leaves"], y["leaves"], strict=True))
            res[setting] = {
                "same_structure_and_thresholds": same,
                "nodes": [len(x["structure"]), len(y["structure"])],
                "max_leaf_abs_diff": leaf,
            }  # noqa: E501
        return res

    return {
        "what": "3 trees, 200,000 x 85 synthetic rows (numpy PCG64), seed 3, nthread 1",
        "builds": {n: {"platform": r["platform"], "machine": r["machine"], **r["build"]} for n, r in runs.items()},
        "mac_vs_linux_arm64": compare(runs["mac"], runs["linux_arm64_python311"]),
        "mac_vs_aws_image_amd64": compare(runs["mac"], runs["aws_image_amd64"]),
        "linux_arm64_vs_aws_image_amd64": compare(runs["linux_arm64_python311"], runs["aws_image_amd64"]),
    }  # fmt: skip


def linux_fit() -> dict[str, Any] | None:
    """The S script run locally in a Linux arm64 container (if that run exists): its report."""
    import xgboost as xgb

    if not (LINUX_DIR / "aml-xgb.ubj").is_file():
        return {
            "result": None,
            "note": "attempted twice (S's train.py on the exported Parquet in a python:3.11 "
            "Linux arm64 container); both runs were killed by the out-of-memory killer at "
            "Docker's 12 GB limit (exit 137, OOMKilled) before the matrices were built. No "
            "result; nothing in this diagnosis relies on it.",
        }
    rep = json.loads((LINUX_DIR / "report.json").read_text())
    s, lx = xgb.Booster(), xgb.Booster()
    s.load_model(S_DIR / "aml-xgb.ubj")
    lx.load_model(LINUX_DIR / "aml-xgb.ubj")
    keep = (
        "best_iteration",
        "rounds_trained",
        "val_pr_auc",
        "val_roc_auc",
        "fit_seconds",
        "nthread",
    )
    return {
        "report": {k: rep[k] for k in keep},
        "trees_vs_sagemaker_S": first_differing_tree(s, lx),
    }


def training_params(report_s: dict[str, Any], report_l2: dict[str, Any]) -> dict[str, Any]:
    """The training-time parameters, which a saved model file does not keep (seed, sampling, threads).

    L's are the recipe of `ml/train.py` (BASE_PARAMS plus seed 3; the champion's own `train.json`
    does not record nthread: XGBoost's default is every core, 12 on this Mac). S's and L2's are the
    `params` their `report.json` recorded as passed to `xgb.train`.
    """
    from ml import train as ml_train

    base = dict(ml_train.BASE_PARAMS)
    return {
        "recipe_ml_train_BASE_PARAMS": base,
        "S_equal_to_recipe": {k: report_s["params"].get(k) == v for k, v in base.items()},
        "L2_equal_to_recipe": {k: report_l2["params"].get(k) == v for k, v in base.items()},
        "S_seed_nthread": [report_s["params"]["seed"], report_s["params"]["nthread"]],
        "L2_seed_nthread": [report_l2["params"]["seed"], report_l2["params"]["nthread"]],
        "L_seed_nthread": [3, "default (all cores: 12 on the laptop)"],
        "all_recipe_params_equal": all(report_s["params"].get(k) == v for k, v in base.items())
        and all(report_l2["params"].get(k) == v for k, v in base.items()),
    }


def job_record(job: str) -> dict[str, Any]:
    from ops import sagemaker_job as sj

    account = sj.account_id()
    d = sj.session().client("sagemaker").describe_training_job(TrainingJobName=job)
    keep = (
        "TrainingJobStatus", "HyperParameters", "AlgorithmSpecification", "ResourceConfig",
        "StoppingCondition", "TrainingTimeInSeconds", "BillableTimeInSeconds", "Environment",
    )  # fmt: skip
    rec = {k: d.get(k) for k in keep}
    algo = dict(rec["AlgorithmSpecification"])
    algo.pop("MetricDefinitions", None)
    rec["AlgorithmSpecification"] = algo
    text = json.dumps(rec, default=str)
    return json.loads(text.replace(account, "<account>"))


def flat(d: Any, prefix: str = "") -> dict[str, Any]:
    out: dict[str, Any] = {}
    if isinstance(d, dict):
        for k, v in d.items():
            out.update(flat(v, f"{prefix}{k}."))
    elif isinstance(d, list) and len(d) < 8:
        out[prefix[:-1]] = d
    else:
        out[prefix[:-1]] = d
    return out


def config_of(booster: Any) -> dict[str, Any]:
    return flat(json.loads(booster.save_config()))


def diff(a: dict[str, Any], b: dict[str, Any]) -> dict[str, list[Any]]:
    return {k: [a.get(k), b.get(k)] for k in sorted(set(a) | set(b)) if a.get(k) != b.get(k)}


def first_differing_tree(a: Any, b: Any) -> dict[str, Any]:
    ta, tb = a.get_dump(dump_format="json"), b.get_dump(dump_format="json")
    same_prefix = 0
    for x, y in zip(ta, tb, strict=False):
        if x != y:
            break
        same_prefix += 1
    out: dict[str, Any] = {
        "trees_a": len(ta),
        "trees_b": len(tb),
        "identical_leading_trees": same_prefix,
    }
    if same_prefix < min(len(ta), len(tb)):
        na, nb = json.loads(ta[same_prefix]), json.loads(tb[same_prefix])
        out["first_differing_tree"] = same_prefix
        out["node_a"] = _head(na)
        out["node_b"] = _head(nb)
    return out


def _head(node: dict[str, Any]) -> dict[str, Any]:
    keys = ("split", "split_condition", "yes", "no", "missing", "nodeid")
    return {k: node[k] for k in keys if k in node} | {"children": len(node.get("children", []))}


def schema_of_export() -> dict[str, Any]:
    import pyarrow.parquet as pq

    from ml import data

    names = data.feature_names()
    sch = pq.read_schema(next(iter(sorted((EXPORT / "train").glob("part-*.parquet")))))
    cols = [f.name for f in sch]
    types = {f.name: str(f.type) for f in sch}
    feat = [c for c in cols if c not in ("tx_id", "y")]
    return {
        "export_columns_equal_repository_feature_list": feat == names,
        "export_feature_types": sorted({types[c] for c in feat}),
        "export_label_type": types.get("y"),
        "n_features": len(feat),
    }


def main() -> int:
    import mlflow
    import xgboost as xgb

    from batch.spark import common
    from ml import registry

    common.require_data_root()
    report_s = json.loads((S_DIR / "report.json").read_text())
    report_l2 = json.loads((L2_DIR / "report.json").read_text())
    mlflow.set_tracking_uri("http://localhost:5001")
    model_l = mlflow.xgboost.load_model(
        f"models:/{registry.MODEL_NAME}@{registry.champion_alias('hi_medium')}"
    )
    model_s, model_l2 = xgb.Booster(), xgb.Booster()
    model_s.load_model(S_DIR / "aml-xgb.ubj")
    model_l2.load_model(L2_DIR / "aml-xgb.ubj")
    job = json.loads((ROOT / "results/M12/hi_large/sagemaker_train.json").read_text())["job"]
    cfg_l, cfg_s, cfg_l2 = config_of(model_l), config_of(model_s), config_of(model_l2)
    doc: dict[str, Any] = {
        "check": "why the SageMaker-trained model differs from the local champion (after D92)",
        "job": job,
        "versions_local": local_versions(),
        "versions_in_aws_image_after_the_jobs_pip_install": image_versions(),
        "versions_the_job_reported_itself": {"xgboost": report_s["xgboost"]},
        "model_json_version_field": {
            "champion_L": json.loads(model_l.save_raw("json"))["version"],
            "sagemaker_S": json.loads(model_s.save_raw("json"))["version"],
            "local_rerun_L2": json.loads(model_l2.save_raw("json"))["version"],
        },
        "job_record": job_record(job),
        "fit_reports": {
            "sagemaker_S": {
                k: report_s[k]
                for k in (
                    "params",
                    "nthread",
                    "best_iteration",
                    "rounds_trained",
                    "val_pr_auc",
                    "xgboost",
                )
            },
            "local_rerun_L2": {
                k: report_l2[k]
                for k in (
                    "params",
                    "nthread",
                    "best_iteration",
                    "rounds_trained",
                    "val_pr_auc",
                    "xgboost",
                )
            },
        },
        "note_on_config": "a loaded model file keeps only the model's own configuration (device, objective, tree parameters), not the training-time seed, sampling or threads: those are compared in `training_params`",
        "training_params": training_params(report_s, report_l2),
        "config_diff_L_vs_S": diff(cfg_l, cfg_s),
        "config_diff_L_vs_L2": diff(cfg_l, cfg_l2),
        "trees_L_vs_S": first_differing_tree(model_l, model_s),
        "trees_L_vs_L2": first_differing_tree(model_l, model_l2),
        "data_path": schema_of_export(),
        "sampling_probe": probe_runs(),
        "s_script_in_linux_arm64_container_locally": linux_fit(),
        **common.provenance(),
    }
    OUT.parent.mkdir(parents=True, exist_ok=True)
    common.write_json(OUT, doc)
    print(
        json.dumps(
            {k: doc[k] for k in ("sampling_probe", "s_script_in_linux_arm64_container_locally")},
            indent=1,
            default=str,
        )[:3500]
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
