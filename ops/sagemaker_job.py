"""M12: launch and read the SageMaker jobs (train the HI-Medium champion, score HI-Large).

    uv run python -m ops.sagemaker_job export            # local, free: HI-Medium -> Parquet parts
    uv run python -m ops.sagemaker_job upload            # [AWS] parts and job code -> the bucket
    uv run python -m ops.sagemaker_job train [--instance T] [--nthread N]   # [AWS, BILLS]
    uv run python -m ops.sagemaker_job score [--trial]   # [AWS, BILLS]: score all of HI-Large
    uv run python -m ops.sagemaker_job plan-train|plan-score   # print the request, create nothing

The `cloud-sagemaker-*` make targets call this; each AWS-creating one waits for the owner's yes.
Every request is built by a pure function (`training_request`, `processing_request`) so the safety
properties are tested without AWS: a max-runtime cap, one attempt (no retries), on-demand (no
spot), no VPC, no `test` channel, no label channel for scoring. Costs are READ from the job
descriptions (billable seconds) times the on-demand price in `results/M12/preflight.json`; nothing
is estimated after the fact.
"""

from __future__ import annotations

import argparse
import json
import os
import subprocess
import tarfile
import time
from collections.abc import Mapping, Sequence
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parents[1]
PROFILE = os.environ.get("AML_AWS_PROFILE", "stream-aml")
REGION = "us-east-2"
# AWS-owned framework image (sagemaker.image_uris.retrieve, sagemaker<3): python and pip, no GPU use
IMAGE = f"257758044811.dkr.ecr.{REGION}.amazonaws.com/sagemaker-xgboost:3.0-5"
XGBOOST = "3.2.0"  # the local version (uv.lock); pinned in the job, not the image's own
PYICEBERG = "0.12.0"
DS = "hi_medium"
EXPORT_DIR = Path(os.environ.get("AML_DATA_ROOT", "/Volumes/Shekar_ssd/project_2")) / "tmp" / "m12"
OUT = ROOT / "results" / "M12" / "hi_large"
MODEL_DIR = ROOT / "var" / "m12" / "model"  # S: the SageMaker-trained model (D93)
MODEL_DIR_L = ROOT / "var" / "m12" / "model_L"  # L: the local champion, saved from MLflow (D93)
MODEL_DIR_T = (
    ROOT / "var" / "m13" / "model_T"
)  # T: the tuned model (M13, D96), `eval.m13_t_eval export`
OUT_T = ROOT / "results" / "M13" / "hi_large"
PREFLIGHT = ROOT / "results" / "M12" / "preflight.json"

# big -> medium (D90): CPU XGBoost on the CPU of a GPU instance, the only training quota there is.
TRAIN_PREFERENCE = ("ml.g6.12xlarge", "ml.g5.12xlarge", "ml.g5.8xlarge", "ml.g6.8xlarge",
                    "ml.g5.4xlarge", "ml.g6.4xlarge")  # fmt: skip
SCORE_INSTANCE, SCORE_COUNT = "ml.t3.xlarge", 2  # quotas: t3.xlarge 2, t3.large 4 (4 in total)
# with 12 threads (the local fit's) a 16-vCPU type does the same work for a third of the price
SMALL_TRAIN_PREFERENCE = ("ml.g6.4xlarge", "ml.g5.4xlarge")
TRAIN_MAX_SECONDS = 4500  # the cap: 75 minutes
SCORE_MAX_SECONDS = 10800  # the cap: 3 hours
PART_ROWS = 2_000_000  # a multiple of the 500,000-row batch of ml/train.py (D47)
BATCH_ROWS = 500_000
TEST_WORDS = ("test",)

CODE_DIR = ROOT / "infra" / "sagemaker"


def session() -> Any:
    import boto3

    return boto3.Session(profile_name=PROFILE, region_name=REGION)


# --- pure request builders (tested) -----------------------------------------------------------


def account_id() -> str:
    """The signed-in account (never written into the repo)."""
    return str(session().client("sts").get_caller_identity()["Account"])


def bucket(account: str) -> str:
    return f"stream-aml-sagemaker-{account}"


def role_arn(account: str) -> str:
    return f"arn:aws:iam::{account}:role/stream-aml-sagemaker-job"


def s3(account: str, *parts: str) -> str:
    return "s3://" + "/".join([bucket(account), *parts])


def channel(name: str, uri: str) -> dict[str, Any]:
    return {
        "ChannelName": name,
        "DataSource": {
            "S3DataSource": {
                "S3DataType": "S3Prefix",
                "S3Uri": uri,
                "S3DataDistributionType": "FullyReplicated",
            }
        },
        "InputMode": "File",
    }


# The image's `pip` is Python 3.8's; its `python` (conda 3.10) needs `python -m pip` (2026-12-05).
FAILURE_FILE = "/opt/ml/output/failure"  # its text becomes the job's FailureReason
PROCESSING_LOG = "output/score/job-$HOSTNAME.log"  # under /opt/ml/processing, made by the service


def logged(cmd: str, tail_to: str, mkdir: bool = False) -> str:
    """Run `cmd`, keep its output, and on failure leave the last 900 bytes in `tail_to`.

    The jobs' CloudWatch streams did not appear on the first attempt, so the reason for a failure
    is also carried in the job description (training) or the score prefix (processing). One
    `ContainerArguments` element may be 256 characters at most, hence the compact form.
    """
    make = f"mkdir -p $(dirname {tail_to});" if mkdir else ""
    return (
        f"({cmd})2>&1|tee /tmp/j;r=${{PIPESTATUS[0]}};"
        f"[ $r = 0 ]||{{ {make}tail -c900 /tmp/j>{tail_to};}};exit $r"
    )


def training_request(
    account: str, job: str, instance: str, nthread: int, seed: int = 3
) -> dict[str, Any]:
    """CreateTrainingJob. On-demand, one attempt, capped, no VPC; channels: train, val, code."""
    install = f"python -m pip install -q xgboost=={XGBOOST} pyarrow scikit-learn"
    return {
        "TrainingJobName": job,
        "RoleArn": role_arn(account),
        "AlgorithmSpecification": {
            "TrainingImage": IMAGE,
            "TrainingInputMode": "File",
            "ContainerEntrypoint": ["/bin/bash", "-c"],
            "ContainerArguments": [
                logged(f"{install}&&python /opt/ml/input/data/code/train.py", FAILURE_FILE)
            ],
        },
        "HyperParameters": {"seed": str(seed), "nthread": str(nthread)},
        "InputDataConfig": [
            channel("train", s3(account, "input", DS, "train") + "/"),
            channel("val", s3(account, "input", DS, "val") + "/"),
            channel("code", s3(account, "code", "train") + "/"),
        ],
        "OutputDataConfig": {"S3OutputPath": s3(account, "output", "train")},
        "ResourceConfig": {"InstanceType": instance, "InstanceCount": 1, "VolumeSizeInGB": 60},
        "StoppingCondition": {"MaxRuntimeInSeconds": TRAIN_MAX_SECONDS},
        # no RetryStrategy key: the service default is no retry
        "EnableManagedSpotTraining": False,
        "EnableNetworkIsolation": False,  # pip needs the network; no VPC is configured either
        "Tags": [{"Key": "project", "Value": "stream-aml"}, {"Key": "stack", "Value": "sagemaker"}],
    }


# The T-only scoring job (D96) reads the model from under `output/model/` (the role's read grant)
# and writes under `output/score/` (its write grant), in prefixes of their own.
T_MODEL_PREFIX = ("output", "model", "T-only")


def score_prefix(trial: bool, only_t: bool) -> str:
    return ("T-" if only_t else "") + ("trial" if trial else "all")


def processing_request(
    account: str, job: str, trial: bool = False, only_t: bool = False
) -> dict[str, Any]:
    """CreateProcessingJob: scores `aml_hi_large.features_tx`; inputs: code and the model only.

    `only_t` = the M13 model T alone (D96); otherwise L and S together (D93).
    """
    install = f'python -m pip install -q xgboost=={XGBOOST} "pyiceberg[glue,pyarrow]=={PYICEBERG}"'
    script = "cd /opt/ml/processing;" + logged(
        f'{install}&&python input/code/score.py "$@"', PROCESSING_LOG
    )
    score_args = [
        "--models-dir", "/opt/ml/processing/input/model",
        "--out", "/opt/ml/processing/output/score",
        "--table", "aml_hi_large.features_tx",
        *(["--max-files", "1"] if trial else []),
    ]  # fmt: skip
    return {
        "ProcessingJobName": job,
        "RoleArn": role_arn(account),
        "AppSpecification": {
            "ImageUri": IMAGE,
            "ContainerEntrypoint": ["/bin/bash", "-c"],
            "ContainerArguments": [script, "_", *score_args],  # `_` is $0, the rest is "$@"
        },
        "ProcessingResources": {
            "ClusterConfig": {
                "InstanceCount": SCORE_COUNT,
                "InstanceType": SCORE_INSTANCE,
                "VolumeSizeInGB": 30,
            }
        },
        "ProcessingInputs": [
            {
                "InputName": "code",
                "S3Input": {
                    "S3Uri": s3(account, "code", "score") + "/",
                    "LocalPath": "/opt/ml/processing/input/code",
                    "S3DataType": "S3Prefix",
                    "S3InputMode": "File",
                    "S3DataDistributionType": "FullyReplicated",
                },
            },
            {
                "InputName": "model",
                "S3Input": {
                    "S3Uri": s3(account, *(T_MODEL_PREFIX if only_t else ("output", "model")))
                    + "/",
                    "LocalPath": "/opt/ml/processing/input/model",
                    "S3DataType": "S3Prefix",
                    "S3InputMode": "File",
                    "S3DataDistributionType": "FullyReplicated",
                },
            },
        ],
        "ProcessingOutputConfig": {
            "Outputs": [
                {
                    "OutputName": "score",
                    "S3Output": {
                        "S3Uri": s3(account, "output", "score", score_prefix(trial, only_t)) + "/",
                        "LocalPath": "/opt/ml/processing/output",
                        "S3UploadMode": "Continuous",
                    },
                }
            ]
        },
        "StoppingCondition": {"MaxRuntimeInSeconds": 1800 if trial else SCORE_MAX_SECONDS},
        "Environment": {"AWS_REGION": REGION},
        "Tags": [{"Key": "project", "Value": "stream-aml"}, {"Key": "stack", "Value": "sagemaker"}],
    }


def preference_for(nthread: int) -> tuple[str, ...]:
    """Instance types to try, in order: sized to the thread count (a type with far more vCPUs than
    threads only costs more), the larger types after the small ones when 12 threads is not asked."""
    return SMALL_TRAIN_PREFERENCE if nthread <= 16 else TRAIN_PREFERENCE


def max_usd(instance: str, seconds: int) -> float:
    return round(price_per_hour(instance, "training") * seconds / 3600, 2)


def active_jobs(sm: Any) -> list[str]:
    """Names of training and processing jobs that are still running (they bill until they end)."""
    names: list[str] = []
    for status in ("InProgress", "Stopping"):
        trainings = sm.list_training_jobs(StatusEquals=status)["TrainingJobSummaries"]
        processings = sm.list_processing_jobs(StatusEquals=status)["ProcessingJobSummaries"]
        names += [j["TrainingJobName"] for j in trainings]
        names += [j["ProcessingJobName"] for j in processings]
    return names


def check_no_test_channel(request: Mapping[str, Any]) -> None:
    """The HI-Medium test split is never an input (D90). Raises if a channel or URI hints at it."""
    for ch in request.get("InputDataConfig", []):
        words = (ch["ChannelName"] + ch["DataSource"]["S3DataSource"]["S3Uri"]).lower()
        if any(w in words.replace("latest", "") for w in TEST_WORDS):
            raise ValueError(f"channel {ch['ChannelName']!r} looks like a test split: {words}")


def price_per_hour(instance: str, kind: str) -> float:
    doc = json.loads(PREFLIGHT.read_text())
    return float(doc[f"{kind}_candidates"][instance]["usd_per_hour"])


def training_cost(desc: Mapping[str, Any]) -> dict[str, Any]:
    secs = int(desc.get("BillableTimeInSeconds", 0))
    inst = desc["ResourceConfig"]["InstanceType"]
    rate = price_per_hour(inst, "training")
    return {"billable_seconds": secs, "usd_per_hour": rate, "usd": round(secs / 3600 * rate, 4)}


def processing_cost(desc: Mapping[str, Any]) -> dict[str, Any]:
    start, end = desc.get("ProcessingStartTime"), desc.get("ProcessingEndTime")
    secs = int((end - start).total_seconds()) if start and end else 0
    cfg = desc["ProcessingResources"]["ClusterConfig"]
    rate = price_per_hour(cfg["InstanceType"], "processing")
    return {
        "billable_seconds_per_instance": secs,
        "instances": cfg["InstanceCount"],
        "usd_per_hour_per_instance": rate,
        "usd": round(secs / 3600 * rate * cfg["InstanceCount"], 4),
    }


# --- local export (no AWS) -----------------------------------------------------------------


def export() -> int:
    """HI-Medium train (burn-in applied) and val -> Parquet parts of PART_ROWS rows, tx_id order."""
    import shutil

    import numpy as np
    import pyarrow as pa
    import pyarrow.parquet as pq

    from batch.spark import common
    from ml import data

    common.require_data_root()
    names = data.feature_names()
    spill = EXPORT_DIR / "spill"
    shutil.rmtree(EXPORT_DIR, ignore_errors=True)
    manifest: dict[str, Any] = {"features": names, "part_rows": PART_ROWS}
    for split, burn in (("train", True), ("val", False)):
        sm = data.read_matrix(DS, split, burn_in=burn, spill_to=spill / f"{split}.npy")
        try:
            n = len(sm.x)
            ids = sm.meta["tx_id"].to_numpy()
            y = sm.meta["y"].to_numpy().astype(np.int8)
            if not np.all(np.diff(ids) > 0):
                raise RuntimeError(f"{split}: rows are not in strictly increasing tx_id order")
            out = EXPORT_DIR / split
            out.mkdir(parents=True, exist_ok=True)
            parts = 0
            for lo in range(0, n, PART_ROWS):
                hi = min(lo + PART_ROWS, n)
                block = np.array(sm.x[lo:hi])
                cols: dict[str, Any] = {"tx_id": pa.array(ids[lo:hi]), "y": pa.array(y[lo:hi])}
                for j, name in enumerate(names):
                    cols[name] = pa.array(block[:, j], type=pa.float32())
                pq.write_table(
                    pa.table(cols), out / f"part-{parts:05d}.parquet", compression="zstd"
                )
                parts += 1
            manifest[split] = {"rows": n, "positives": int(y.sum()), "parts": parts,
                               "tx_id_first": int(ids[0]), "tx_id_last": int(ids[-1])}  # fmt: skip
        finally:
            sm.close()
        print(f"{split}: {manifest[split]}")
    shutil.rmtree(spill, ignore_errors=True)
    assert PART_ROWS % BATCH_ROWS == 0
    (EXPORT_DIR / "manifest.json").write_text(json.dumps(manifest, indent=2))
    print(f"-> {EXPORT_DIR}")
    return 0


# --- AWS actions ---------------------------------------------------------------------------


def aws_cli(*args: str) -> None:
    subprocess.run(["aws", "--profile", PROFILE, "--region", REGION, *args], check=True)


def upload() -> int:
    account = account_id()
    if not (EXPORT_DIR / "manifest.json").is_file():
        raise SystemExit(f"nothing exported: run `make sagemaker-export` first ({EXPORT_DIR})")
    present = {p.name for p in EXPORT_DIR.iterdir() if p.is_dir()}
    if present - {"train", "val"}:
        raise SystemExit(f"unexpected export directories {present}: only train and val go up")
    for split in ("train", "val"):
        aws_cli(
            "s3",
            "sync",
            str(EXPORT_DIR / split),
            s3(account, "input", DS, split) + "/",
            "--only-show-errors",
        )
    for kind in ("train", "score"):
        aws_cli("s3", "cp", str(CODE_DIR / f"{kind}.py"), s3(account, "code", kind, f"{kind}.py"),
                "--only-show-errors")  # fmt: skip
    print(f"uploaded to {s3(account)}")
    return 0


def wait_training(sm: Any, job: str, poll: int = 30) -> dict[str, Any]:
    while True:
        d = sm.describe_training_job(TrainingJobName=job)
        print(f"[{time.strftime('%H:%M:%S')}] {job}: {d['TrainingJobStatus']} / "
              f"{d.get('SecondaryStatus')}", flush=True)  # fmt: skip
        if d["TrainingJobStatus"] in ("Completed", "Failed", "Stopped"):
            return d
        time.sleep(poll)


def train(instance: str | None, nthread: int) -> int:
    import botocore.exceptions

    from batch.spark import common

    account = account_id()
    sm = session().client("sagemaker")
    stamp = time.strftime("%Y%m%d-%H%M%S")
    order = [instance] if instance else list(preference_for(nthread))
    running = active_jobs(sm)
    if running:
        raise SystemExit(f"jobs are still running (they bill): {running}; stop or wait first")
    job = None
    for inst in order:
        name = f"aml-xgb-hi-medium-{stamp}"
        req = training_request(account, name, inst, nthread)
        check_no_test_channel(req)
        print(f"starting {name} on {inst}: cap {TRAIN_MAX_SECONDS} s = at most "
              f"${max_usd(inst, TRAIN_MAX_SECONDS)}", flush=True)  # fmt: skip
        try:
            sm.create_training_job(**req)
            job = name
            break
        except botocore.exceptions.ClientError as e:
            code = e.response["Error"]["Code"]
            if code == "ResourceLimitExceeded":
                print(f"{inst}: {e.response['Error']['Message'][:160]}")
                continue
            raise
    if job is None:
        raise SystemExit("no instance type in the preference list could be started (quota)")
    try:
        d = wait_training(sm, job)
    except KeyboardInterrupt:
        print(f"interrupted: stopping {job}")
        sm.stop_training_job(TrainingJobName=job)
        raise
    if d["TrainingJobStatus"] != "Completed":
        print(d.get("FailureReason"))
        return 1
    MODEL_DIR.mkdir(parents=True, exist_ok=True)
    artifact = d["ModelArtifacts"]["S3ModelArtifacts"]
    tar = MODEL_DIR / "model.tar.gz"
    aws_cli("s3", "cp", artifact, str(tar), "--only-show-errors")
    with tarfile.open(tar) as t:
        t.extractall(MODEL_DIR, filter="data")
    # the scoring job reads the model from its own prefix, not from the tarball
    upload_model(account, "S", MODEL_DIR)
    cost = training_cost(d)
    OUT.mkdir(parents=True, exist_ok=True)
    common.write_json(
        OUT / "sagemaker_train.json",
        {
            "check": "SageMaker training of the HI-Medium champion recipe (M12 step 4, D90)",
            "job": job,
            "instance_type": d["ResourceConfig"]["InstanceType"],
            "nthread": nthread,
            "image": IMAGE,
            "xgboost_pinned": XGBOOST,
            "status": d["TrainingJobStatus"],
            "training_seconds": d.get("TrainingTimeInSeconds"),
            **cost,
            "report": json.loads((MODEL_DIR / "report.json").read_text())
            | {"features": "85 names"},
            "model_artifact": artifact.replace(account, "<account>"),  # no account ID in the repo
            "match_check": "see match_check.json",
            **common.provenance(),
        },
    )
    print(f"{job}: {cost}")
    return 0


def upload_model(account: str, name: str, directory: Path) -> None:
    """Put a model's two files under output/model/<name>/ (the scoring job reads that prefix)."""
    for f in ("aml-xgb.ubj", "report.json"):
        if not (directory / f).is_file():
            raise SystemExit(f"{directory / f} is missing")
        aws_cli("s3", "cp", str(directory / f), s3(account, "output", "model", name, f),
                "--only-show-errors")  # fmt: skip


def export_champion() -> int:
    """Save the local champion (L) as a file the scoring job can load. Local, no AWS call."""
    import hashlib

    import mlflow
    import numpy as np
    import xgboost as xgb

    from batch.spark import common
    from ml import data, registry

    mlflow.set_tracking_uri("http://localhost:5001")
    version = registry.resolve_version(mlflow.MlflowClient(), DS)
    booster = mlflow.xgboost.load_model(f"models:/{registry.MODEL_NAME}/{version}")
    MODEL_DIR_L.mkdir(parents=True, exist_ok=True)
    path = MODEL_DIR_L / "aml-xgb.ubj"
    booster.save_model(path)
    names = data.feature_names()
    best = int(booster.best_iteration)
    # the saved file must predict exactly what the registered model predicts
    probe = np.random.default_rng(0).normal(size=(2000, len(names))).astype(np.float32)
    saved = xgb.Booster()
    saved.load_model(path)
    same = np.array_equal(
        booster.predict(xgb.DMatrix(probe, feature_names=names), iteration_range=(0, best + 1)),
        saved.predict(xgb.DMatrix(probe, feature_names=names), iteration_range=(0, best + 1)),
    )
    if not same:
        raise SystemExit("the saved champion predicts differently from the registered one")
    (MODEL_DIR_L / "report.json").write_text(
        json.dumps(
            {
                "model": f"{registry.MODEL_NAME} v{version} (alias {registry.champion_alias(DS)})",
                "features": names,
                "best_iteration": best,
                "xgboost": xgb.__version__,
                "sha256": hashlib.sha256(path.read_bytes()).hexdigest(),
                **common.provenance(),
            },
            indent=2,
        )
    )
    print(f"saved champion v{version} (best iteration {best}) to {MODEL_DIR_L}")
    return 0


def score(trial: bool, only_t: bool = False) -> int:
    from batch.spark import common

    account = account_id()
    sm = session().client("sagemaker")
    tag = "-T" if only_t else ""
    name = f"aml-score-hi-large{tag}-{'trial-' if trial else ''}{time.strftime('%Y%m%d-%H%M%S')}"
    running = active_jobs(sm)
    if running:
        raise SystemExit(f"jobs are still running (they bill): {running}; stop or wait first")
    models = {"T": MODEL_DIR_T} if only_t else {"S": MODEL_DIR, "L": MODEL_DIR_L}
    for directory in models.values():  # every model of the pass, or no job (D93, D96)
        for f in ("aml-xgb.ubj", "report.json"):
            if not (directory / f).is_file():
                raise SystemExit(f"{directory / f} is missing: export the model first")
    for model_name, directory in models.items():
        if only_t:
            upload_model(account, f"T-only/{model_name}", directory)
        else:
            upload_model(account, model_name, directory)
    aws_cli("s3", "cp", str(CODE_DIR / "score.py"), s3(account, "code", "score", "score.py"),
            "--only-show-errors")  # fmt: skip
    rate = price_per_hour(SCORE_INSTANCE, "processing")
    request = processing_request(account, name, trial, only_t)
    cap = request["StoppingCondition"]["MaxRuntimeInSeconds"]
    print(f"starting {name}: {SCORE_COUNT} x {SCORE_INSTANCE}, cap {cap} s = at most "
          f"${round(rate * SCORE_COUNT * cap / 3600, 2)}", flush=True)  # fmt: skip
    sm.create_processing_job(**request)
    try:
        while True:
            d = sm.describe_processing_job(ProcessingJobName=name)
            print(f"[{time.strftime('%H:%M:%S')}] {name}: {d['ProcessingJobStatus']}", flush=True)
            if d["ProcessingJobStatus"] in ("Completed", "Failed", "Stopped"):
                break
            time.sleep(30)
    except KeyboardInterrupt:
        print(f"interrupted: stopping {name}")
        sm.stop_processing_job(ProcessingJobName=name)
        raise
    cost = processing_cost(d)
    doc = {
        "job": name,
        "trial": trial,
        "status": d["ProcessingJobStatus"],
        "failure": d.get("FailureReason"),
        "instance_type": SCORE_INSTANCE,
        **cost,
    }
    out = OUT_T if only_t else OUT
    out.mkdir(parents=True, exist_ok=True)
    common.write_json(out / ("sagemaker_score_trial.json" if trial else "sagemaker_score.json"),
                      {**doc, **common.provenance()})  # fmt: skip
    print(doc)
    return 0 if d["ProcessingJobStatus"] == "Completed" else 1


ATHENA_PRICE_PER_TB = 5.0  # USD, on-demand (AWS Athena pricing page)
LABEL_QUERY = (
    "UNLOAD (SELECT tx_id, is_laundering AS y, split, owner_bank_id AS bank, event_ts_ms "
    "FROM aml_hi_large.raw_transactions) TO '{uri}' WITH (format = 'PARQUET', compression = 'ZSTD')"
)
SCORES_DIR = ROOT / "var" / "m12" / "scores"
SCORES_DIR_T = (
    ROOT / "var" / "m13" / "scores"
)  # T alone (D96); the labels are the ones in LABELS_DIR
LABELS_DIR = ROOT / "var" / "m12" / "labels"


def fetch_scores(only_t: bool = False, trial: bool = False) -> int:
    """Download the scoring job's output and check its row count against the table's."""
    account = account_id()
    scores_dir = SCORES_DIR_T if only_t else SCORES_DIR
    out = OUT_T if only_t else OUT
    aws_cli("s3", "sync", s3(account, "output", "score", score_prefix(trial, only_t)) + "/",
            str(scores_dir), "--only-show-errors")  # fmt: skip
    # the job's output LocalPath is the parent, so the files sit in a `score/` sub-directory
    done = [json.loads(p.read_text()) for p in sorted(scores_dir.rglob("done-*.json"))]
    rows = sum(d["rows_scored"] for d in done)
    expected = json.loads(
        (ROOT / "results" / "M09" / "hi_large" / "source_counts.json").read_text()
    )["rows"]
    recorded = {d["table_rows_recorded"] for d in done}
    print(f"{len(done)} instance reports, {rows:,} rows scored; the lake has {expected:,}; "
          f"the table's snapshot says {recorded}")  # fmt: skip
    if rows != expected:
        print("ROW COUNT MISMATCH: do not evaluate")
        return 1
    from batch.spark import common

    out.mkdir(parents=True, exist_ok=True)
    common.write_json(
        out / ("scoring_instances_trial.json" if trial else "scoring_instances.json"),
        {
            "check": "per-instance throughput of the full scoring pass (D93)",
            "instances": [
                {
                    **{
                        k: d[k] for k in ("host", "shard", "files_scored", "rows_scored", "seconds")
                    },
                    "rows_per_second": round(d["rows_scored"] / d["seconds"]),
                }
                for d in done
            ],  # fmt: skip
            "rows_scored": rows,
            "rows_in_the_lake": expected,
            **common.provenance(),
        },
    )
    return 0


def idle_check() -> int:
    """Exit 1 if a job is still running: `cloud-sagemaker-down` must not remove the role and the
    bucket under a billing job."""
    running = active_jobs(session().client("sagemaker"))
    if running:
        print(f"REFUSED: still running: {running}")
        return 1
    print("no training or processing job is running")
    return 0


def labels() -> int:
    """The evaluation's ONE read of the HI-Large labels: an Athena UNLOAD, then a download."""
    from batch.spark import common

    account = account_id()
    athena = session().client("athena")
    uri = s3(account, "output", "labels") + "/"
    qid = athena.start_query_execution(
        QueryString=LABEL_QUERY.format(uri=uri),
        QueryExecutionContext={"Database": "aml_hi_large"},
        WorkGroup="stream-aml",
    )["QueryExecutionId"]
    while True:
        q = athena.get_query_execution(QueryExecutionId=qid)["QueryExecution"]
        if q["Status"]["State"] in ("SUCCEEDED", "FAILED", "CANCELLED"):
            break
        time.sleep(5)
    if q["Status"]["State"] != "SUCCEEDED":
        print(q["Status"].get("StateChangeReason"))
        return 1
    scanned = int(q["Statistics"]["DataScannedInBytes"])
    aws_cli("s3", "sync", uri, str(LABELS_DIR), "--only-show-errors")
    OUT.mkdir(parents=True, exist_ok=True)
    common.write_json(
        OUT / "labels_read.json",
        {
            "check": "the evaluation's read of the HI-Large labels (D90): Athena UNLOAD",
            "query_execution_id": qid,
            "query": LABEL_QUERY.format(uri="<bucket>/output/labels/"),
            "data_scanned_bytes": scanned,
            "usd": round(max(scanned, 10 * 1024 * 1024) / 1e12 * ATHENA_PRICE_PER_TB, 4),
            **common.provenance(),
        },
    )
    print(f"{scanned:,} bytes scanned -> {LABELS_DIR}")
    return 0


def main(argv: Sequence[str] | None = None) -> int:
    p = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    sub = p.add_subparsers(dest="cmd", required=True)
    sub.add_parser("export")
    sub.add_parser("upload")
    sub.add_parser("export-champion")
    f = sub.add_parser("fetch-scores")
    f.add_argument("--only-t", action="store_true", help="T's scores (M13, D96)")
    f.add_argument("--trial", action="store_true", help="the trial prefix: one file per instance")
    sub.add_parser("labels")
    sub.add_parser("idle-check")
    t = sub.add_parser("train")
    t.add_argument("--instance")
    t.add_argument("--nthread", type=int, default=12, help="the local fit used 12 cores")
    s = sub.add_parser("score")
    s.add_argument("--trial", action="store_true", help="one file per instance; a throughput probe")
    s.add_argument("--only-t", action="store_true", help="score with T alone (M13, D96)")
    pt = sub.add_parser("plan-train")
    pt.add_argument("--instance", default=TRAIN_PREFERENCE[0])
    pt.add_argument("--nthread", type=int, default=12)
    ps = sub.add_parser("plan-score")
    ps.add_argument("--trial", action="store_true")
    ps.add_argument("--only-t", action="store_true")
    args = p.parse_args(argv)
    if args.cmd == "export":
        return export()
    if args.cmd == "upload":
        return upload()
    if args.cmd == "export-champion":
        return export_champion()
    if args.cmd == "fetch-scores":
        return fetch_scores(args.only_t, args.trial)
    if args.cmd == "labels":
        return labels()
    if args.cmd == "idle-check":
        return idle_check()
    if args.cmd == "train":
        return train(args.instance, args.nthread)
    if args.cmd == "score":
        return score(args.trial, args.only_t)
    if args.cmd == "plan-train":
        print(
            json.dumps(training_request("<account>", "PLAN", args.instance, args.nthread), indent=2)
        )
    else:
        print(
            json.dumps(processing_request("<account>", "PLAN", args.trial, args.only_t), indent=2)
        )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
