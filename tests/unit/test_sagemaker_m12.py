"""M12: the job requests are safe by construction, and the two container scripts do what D90 says.

No AWS call is made. The container scripts live in `infra/sagemaker/` (not a package), so they are
loaded by path.
"""

import importlib.util
import json
from datetime import datetime, timedelta
from pathlib import Path
from types import ModuleType

import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq
import pytest
import xgboost as xgb

from ops import sagemaker_job as sj

pytestmark = pytest.mark.unit
ROOT = Path(__file__).resolve().parents[2]
ACCOUNT = "123456789012"


def load(name: str) -> ModuleType:
    spec = importlib.util.spec_from_file_location(
        f"m12_{name}", ROOT / "infra" / "sagemaker" / f"{name}.py"
    )
    assert spec and spec.loader
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


# --- requests -------------------------------------------------------------------------------


def test_the_training_request_is_capped_single_attempt_on_demand_and_has_no_test_channel() -> None:
    req = sj.training_request(ACCOUNT, "job", "ml.g6.12xlarge", 12)
    assert req["StoppingCondition"]["MaxRuntimeInSeconds"] <= 7200
    assert "RetryStrategy" not in req  # the default is no retry
    assert req["EnableManagedSpotTraining"] is False and "VpcConfig" not in req
    assert [c["ChannelName"] for c in req["InputDataConfig"]] == ["train", "val", "code"]
    sj.check_no_test_channel(req)
    assert req["RoleArn"].endswith(":role/stream-aml-sagemaker-job")
    assert ACCOUNT in req["OutputDataConfig"]["S3OutputPath"]
    assert f"xgboost=={sj.XGBOOST}" in req["AlgorithmSpecification"]["ContainerArguments"][0]
    assert req["HyperParameters"] == {"seed": "3", "nthread": "12"}


def test_a_test_channel_is_refused() -> None:
    req = sj.training_request(ACCOUNT, "job", "ml.g5.4xlarge", 12)
    req["InputDataConfig"].append(
        sj.channel("test", sj.s3(ACCOUNT, "input", "hi_medium", "test") + "/")
    )
    with pytest.raises(ValueError):
        sj.check_no_test_channel(req)


def test_the_processing_request_reads_only_features_and_the_model() -> None:
    req = sj.processing_request(ACCOUNT, "score")
    assert [i["InputName"] for i in req["ProcessingInputs"]] == ["code", "model"]
    args = " ".join(req["AppSpecification"]["ContainerArguments"])
    assert "aml_hi_large.features_tx" in args
    for forbidden in ("raw_transactions", "is_laundering", "split", "label", "patterns"):
        assert forbidden not in args
    assert req["StoppingCondition"]["MaxRuntimeInSeconds"] <= 14400
    cfg = req["ProcessingResources"]["ClusterConfig"]
    assert cfg["InstanceType"] == "ml.t3.xlarge" and cfg["InstanceCount"] <= 2  # the quota
    assert "--max-files 1" not in args
    trial = sj.processing_request(ACCOUNT, "t", trial=True)
    assert "--max-files 1" in " ".join(trial["AppSpecification"]["ContainerArguments"])
    assert (
        trial["StoppingCondition"]["MaxRuntimeInSeconds"]
        < req["StoppingCondition"]["MaxRuntimeInSeconds"]
    )


def test_costs_are_billable_seconds_times_the_listed_price() -> None:
    cost = sj.training_cost(
        {"BillableTimeInSeconds": 1800, "ResourceConfig": {"InstanceType": "ml.g5.8xlarge"}}
    )
    assert cost["usd"] == pytest.approx(1800 / 3600 * 3.06)
    t0 = datetime(2026, 12, 6, 12, 0)
    pc = sj.processing_cost({
        "ProcessingStartTime": t0, "ProcessingEndTime": t0 + timedelta(seconds=3600),
        "ProcessingResources": {"ClusterConfig": {"InstanceType": "ml.t3.xlarge",
                                                  "InstanceCount": 2}},
    })  # fmt: skip
    assert pc["usd"] == pytest.approx(0.4)


def test_the_export_part_size_keeps_the_local_batch_boundaries() -> None:
    assert sj.PART_ROWS % sj.BATCH_ROWS == 0 and sj.BATCH_ROWS == 500_000


# --- the training script --------------------------------------------------------------------


def write_part(path: Path, x: np.ndarray, y: np.ndarray, names: list[str]) -> None:
    cols = {"tx_id": pa.array(np.arange(len(x))), "y": pa.array(y.astype(np.int8))}
    cols |= {n: pa.array(x[:, j].astype(np.float32)) for j, n in enumerate(names)}
    pq.write_table(pa.table(cols), path)


def test_the_part_iterator_serves_fixed_batches_in_file_order_and_keeps_nan(tmp_path: Path) -> None:
    train = load("train")
    train.BATCH_ROWS = 3
    names = ["a", "b"]
    x = np.arange(24, dtype=np.float32).reshape(12, 2)
    x[4, 1] = np.nan
    y = (np.arange(12) % 2).astype(np.int8)
    write_part(tmp_path / "part-00000.parquet", x[:6], y[:6], names)
    write_part(tmp_path / "part-00001.parquet", x[6:], y[6:], names)
    files = sorted(tmp_path.glob("part-*.parquet"))
    seen: list[tuple[np.ndarray, np.ndarray]] = []

    def feed(data: np.ndarray, label: np.ndarray, feature_names: list[str]) -> None:
        seen.append((data.copy(), label.copy()))
        assert feature_names == names

    it = train.PartIter(files, names)
    while it.next(feed):
        pass
    assert [len(d) for d, _ in seen] == [3, 3, 3, 3]
    assert np.array_equal(np.vstack([d for d, _ in seen]), x, equal_nan=True)
    assert np.array_equal(np.concatenate([lab for _, lab in seen]), y)
    seen.clear()
    it.reset()
    assert it.next(feed) and np.array_equal(seen[0][0], x[:3], equal_nan=True)  # starts over


def test_the_script_trains_and_reports_on_a_toy_split(tmp_path: Path, monkeypatch) -> None:
    train = load("train")
    rng = np.random.default_rng(0)
    names = [f"f{i}" for i in range(4)]
    x = rng.normal(size=(2000, 4)).astype(np.float32)
    y = (x[:, 0] + 0.3 * rng.normal(size=2000) > 1.0).astype(np.int8)
    for ch, sl in (("train", slice(0, 1500)), ("val", slice(1500, 2000))):
        (tmp_path / "in" / "data" / ch).mkdir(parents=True)
        write_part(tmp_path / "in" / "data" / ch / "part-00000.parquet", x[sl], y[sl], names)
    hp = tmp_path / "hp.json"
    hp.write_text(json.dumps({"seed": "3", "nthread": "2", "max_rounds": "30"}))
    monkeypatch.setattr(train, "CHANNELS", tmp_path / "in" / "data")
    monkeypatch.setattr(train, "MODEL_DIR", tmp_path / "model")
    monkeypatch.setattr(train, "HYPERPARAMETERS", hp)
    assert train.main() == 0
    report = json.loads((tmp_path / "model" / "report.json").read_text())
    assert report["seed"] == 3 and report["variant"] == "unweighted" and report["nthread"] == 2
    assert (
        report["train_rows"] == 1500 and report["val_rows"] == 500 and report["features"] == names
    )
    assert 0.0 < report["val_pr_auc"] <= 1.0
    booster = xgb.Booster()
    booster.load_model(tmp_path / "model" / "aml-xgb.ubj")
    assert booster.num_features() == 4


# --- the scoring script ---------------------------------------------------------------------


def test_files_are_split_round_robin_over_the_sorted_paths() -> None:
    score = load("score")
    files = [f"s3://b/data/{c}.parquet" for c in "edcba"]
    a, b = score.my_files(files, 0, 2), score.my_files(files, 1, 2)
    assert sorted(a + b) == sorted(files) and not set(a) & set(b)
    assert a == ["s3://b/data/a.parquet", "s3://b/data/c.parquet", "s3://b/data/e.parquet"]
    assert score.shard_of({"hosts": ["algo-2", "algo-1"], "current_host": "algo-2"}) == (1, 2)


def test_the_scores_equal_a_local_predict_and_r5_is_the_returned_funds_column(
    tmp_path: Path,
) -> None:
    score = load("score")
    rng = np.random.default_rng(1)
    names = ["f0", "f1", "r_returned_funds_24h"]
    x = rng.normal(size=(600, 3)).astype(np.float32)
    x[:, 2] = (rng.random(600) > 0.9).astype(np.float32)
    x[5, 0] = np.nan
    y = (x[:, 0] > 0.8).astype(int)
    boosters = {}
    for name, seed, best in (("L", 3, 7), ("S", 4, 5)):  # two different models, one pass
        booster = xgb.train(
            {"objective": "binary:logistic", "seed": seed, "subsample": 0.7},
            xgb.DMatrix(x, y, feature_names=names),
            10,
        )
        sub = tmp_path / "models" / name
        sub.mkdir(parents=True)
        booster.save_model(sub / "aml-xgb.ubj")
        (sub / "report.json").write_text(json.dumps({"features": names, "best_iteration": best}))
        boosters[name] = (booster, best)
    data_dir = tmp_path / "feat"
    data_dir.mkdir()
    write_part(data_dir / "a.parquet", x[:400], y[:400], names)
    write_part(data_dir / "b.parquet", x[400:], y[400:], names)
    out = tmp_path / "out"
    rc = score.main(["--models-dir", str(tmp_path / "models"), "--out", str(out),
                     "--local-glob", str(data_dir / "*.parquet")])  # fmt: skip
    assert rc == 0
    got = pa.concat_tables([pq.read_table(f) for f in sorted(out.glob("scores-*.parquet"))])
    # no label, no split, no bank
    assert got.column_names == ["tx_id", "score_L", "score_S", "r5_alert"]
    for name, (booster, best) in boosters.items():
        want = booster.predict(xgb.DMatrix(x, feature_names=names), iteration_range=(0, best + 1))
        assert np.array_equal(got.column(f"score_{name}").to_numpy(), want.astype(np.float32))
    assert not np.array_equal(got.column("score_L").to_numpy(), got.column("score_S").to_numpy())
    assert np.array_equal(got.column("r5_alert").to_numpy(), x[:, 2] == 1.0)
    done = json.loads(next(out.glob("done-*.json")).read_text())
    assert done["rows_scored"] == 600 and done["files_scored"] == 2
    assert done["models"] == {"L": {"best_iteration": 7}, "S": {"best_iteration": 5}}


def test_the_scoring_script_never_names_a_label_or_the_raw_table() -> None:
    text = (ROOT / "infra" / "sagemaker" / "score.py").read_text()
    body = text.split('"""', 2)[2]  # everything after the module docstring
    for word in ("is_laundering", "raw_transactions", "pattern_type", "owner_bank"):
        assert word not in body


def test_a_12_thread_fit_asks_for_a_16_vcpu_type_first_and_the_cap_is_priced() -> None:
    assert sj.preference_for(12) == ("ml.g6.4xlarge", "ml.g5.4xlarge")
    assert sj.preference_for(48)[0] == "ml.g6.12xlarge"
    assert sj.max_usd("ml.g6.4xlarge", sj.TRAIN_MAX_SECONDS) == pytest.approx(2.07, abs=0.01)


def test_active_jobs_lists_what_still_bills() -> None:
    class Fake:
        def list_training_jobs(self, StatusEquals):
            return {
                "TrainingJobSummaries": [{"TrainingJobName": "t"}]
                if StatusEquals == "InProgress"
                else []
            }

        def list_processing_jobs(self, StatusEquals):
            return {
                "ProcessingJobSummaries": [{"ProcessingJobName": "p"}]
                if StatusEquals == "Stopping"
                else []
            }

    assert sj.active_jobs(Fake()) == ["t", "p"]


def test_install_uses_python_dash_m_pip() -> None:
    # The image's bare `pip` is Python 3.8's and cannot see xgboost 3.2.0 (first job failed on it).
    train = sj.training_request(ACCOUNT, "j", "ml.g6.4xlarge", 12)
    score = sj.processing_request(ACCOUNT, "j")
    assert "python -m pip install" in train["AlgorithmSpecification"]["ContainerArguments"][0]
    assert "python -m pip install" in score["AppSpecification"]["ContainerArguments"][0]


def test_logged_keeps_exit_code_and_leaves_the_tail(tmp_path: Path) -> None:
    import subprocess

    tail = tmp_path / "sub" / "failure"
    bad = subprocess.run(
        ["bash", "-c", sj.logged("echo before; echo boom >&2; false", str(tail), mkdir=True)],
        capture_output=True, text=True, check=False,
    )  # fmt: skip
    assert bad.returncode != 0
    assert "boom" in tail.read_text()
    ok_tail = tmp_path / "ok"
    ok = subprocess.run(
        ["bash", "-c", sj.logged("echo fine", str(ok_tail))],
        capture_output=True, text=True, check=False,
    )  # fmt: skip
    assert ok.returncode == 0 and not ok_tail.exists()


def test_every_container_argument_fits_the_256_character_limit() -> None:
    # CreateTrainingJob/CreateProcessingJob reject longer elements (the second launch hit this).
    for req in (
        sj.training_request(ACCOUNT, "j", "ml.g6.4xlarge", 12),
        sj.processing_request(ACCOUNT, "j"),
        sj.processing_request(ACCOUNT, "j", trial=True),
        sj.processing_request(ACCOUNT, "j", only_t=True),
    ):
        spec = req.get("AlgorithmSpecification") or req["AppSpecification"]
        for element in [*spec["ContainerEntrypoint"], *spec["ContainerArguments"]]:
            assert len(element) <= 256, (len(element), element)


def test_the_t_only_request_reads_T_and_writes_prefixes_of_its_own() -> None:
    # D96: T alone; the model comes from under output/model/ and the scores go under output/score/,
    # the two prefixes the role may read and write, and never into the L+S pass's "all"/"trial".
    both = sj.processing_request(ACCOUNT, "s")
    only = sj.processing_request(ACCOUNT, "s", only_t=True)
    model_uri = next(i for i in only["ProcessingInputs"] if i["InputName"] == "model")
    assert model_uri["S3Input"]["S3Uri"].endswith("/output/model/T-only/")
    out = only["ProcessingOutputConfig"]["Outputs"][0]["S3Output"]["S3Uri"]
    assert out.endswith("/output/score/T-all/")
    assert sj.processing_request(ACCOUNT, "s", True, True)["ProcessingOutputConfig"]["Outputs"][0][
        "S3Output"
    ]["S3Uri"].endswith("/output/score/T-trial/")
    assert both["ProcessingOutputConfig"]["Outputs"][0]["S3Output"]["S3Uri"].endswith(
        "/output/score/all/"
    )
    assert only["AppSpecification"] == both["AppSpecification"]  # the same script and arguments
