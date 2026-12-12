"""ops/run_b01.py: the prediction-file gate and the planned matrix (P2-B01.7).

Nothing here starts a run. The gate is the point: a run may start only if `prediction.json` was
written and hashed BEFORE it, so a prediction cannot be fitted to a result it has already seen.
"""

import hashlib
import json
import os
from pathlib import Path
from typing import Any

import pytest

from ops import run_b01 as rb

pytestmark = pytest.mark.unit

T0 = 1_700_000_000.0  # the run start in the gate tests


def seal(run_dir: Path, body: bytes = b'{"predicted_p50_ms": 123}', *, hashed_at: float = T0 - 60):
    run_dir.mkdir(parents=True, exist_ok=True)
    pred = run_dir / "prediction.json"
    pred.write_bytes(body)
    side = run_dir / "prediction.json.sha256"
    side.write_text(f"{hashlib.sha256(body).hexdigest()}  prediction.json\n")
    os.utime(pred, (hashed_at - 5, hashed_at - 5))
    os.utime(side, (hashed_at, hashed_at))
    return pred, side


# --- the gate -----------------------------------------------------------------------------------


def test_a_run_with_a_hashed_earlier_prediction_may_start(tmp_path: Path) -> None:
    seal(tmp_path / "r1")
    rb.check_prediction(tmp_path / "r1", started_at=T0)  # no exception


def test_no_prediction_file_refuses(tmp_path: Path) -> None:
    (tmp_path / "r1").mkdir()
    with pytest.raises(rb.PredictionGate, match="prediction.json does not exist"):
        rb.check_prediction(tmp_path / "r1", started_at=T0)


def test_no_run_directory_refuses(tmp_path: Path) -> None:
    with pytest.raises(rb.PredictionGate, match="does not exist"):
        rb.check_prediction(tmp_path / "nope", started_at=T0)


def test_a_prediction_without_a_hash_sidecar_refuses(tmp_path: Path) -> None:
    pred, side = seal(tmp_path / "r1")
    side.unlink()
    with pytest.raises(rb.PredictionGate, match=r"prediction.json.sha256 does not exist"):
        rb.check_prediction(tmp_path / "r1", started_at=T0)


def test_a_sidecar_written_after_the_run_started_refuses(tmp_path: Path) -> None:
    seal(tmp_path / "r1", hashed_at=T0 + 1)
    with pytest.raises(rb.PredictionGate, match="not older than the run start"):
        rb.check_prediction(tmp_path / "r1", started_at=T0)


def test_a_sidecar_written_at_the_very_start_refuses(tmp_path: Path) -> None:
    seal(tmp_path / "r1", hashed_at=T0)
    with pytest.raises(rb.PredictionGate, match="not older than the run start"):
        rb.check_prediction(tmp_path / "r1", started_at=T0)


def test_a_prediction_edited_after_it_was_hashed_refuses(tmp_path: Path) -> None:
    pred, _ = seal(tmp_path / "r1")
    pred.write_bytes(b'{"predicted_p50_ms": 999}')
    with pytest.raises(rb.PredictionGate, match="does not match its sha256"):
        rb.check_prediction(tmp_path / "r1", started_at=T0)


def test_an_empty_or_unparsable_prediction_refuses(tmp_path: Path) -> None:
    seal(tmp_path / "empty", b"")
    with pytest.raises(rb.PredictionGate, match="empty"):
        rb.check_prediction(tmp_path / "empty", started_at=T0)
    seal(tmp_path / "bad", b"not json")
    with pytest.raises(rb.PredictionGate, match="not valid JSON"):
        rb.check_prediction(tmp_path / "bad", started_at=T0)


def test_a_run_directory_that_already_has_results_refuses(tmp_path: Path) -> None:
    """A second run on the same directory would let a prediction meet a result it has seen."""
    seal(tmp_path / "r1")
    (tmp_path / "r1" / "latency.parquet").write_bytes(b"x")
    with pytest.raises(rb.PredictionGate, match="already has results"):
        rb.check_prediction(tmp_path / "r1", started_at=T0)
    (tmp_path / "r1" / "latency.parquet").unlink()
    (tmp_path / "r1" / rb.STARTED).write_text("{}")
    with pytest.raises(rb.PredictionGate, match="already has results"):
        rb.check_prediction(tmp_path / "r1", started_at=T0)


# --- the matrix ---------------------------------------------------------------------------------


def matrix(**kw: Any) -> list[rb.RunSpec]:
    return rb.build_matrix(poll_timeout_s=0.05, **kw)


def test_the_b1_matrix_is_the_bounds_times_the_pacings_times_two_runs() -> None:
    b1 = [r for r in matrix() if r.experiment == "P2-E-B1"]
    assert len(b1) == 3 * 2 * 2
    assert {r.params["ooo_ms"] for r in b1} == {0, 60_000, 120_000}
    assert {r.params["pacing"]["mode"] for r in b1} == {"rate", "speedup"}
    assert all(r.params["messages"] >= 100_000 for r in b1)  # the PREREG sample size
    assert all(r.params["poll_timeout_s"] == 0.05 for r in b1)  # recorded, never implicit


def test_the_b3_set_is_20_eos_20_alo_and_one_missing_partition() -> None:
    b3 = [r for r in matrix() if r.experiment == "P2-E-B3"]
    kinds = [r.kind for r in b3]
    assert kinds.count("eos-fault") == 20 and kinds.count("alo-kill") == 20
    assert kinds.count("missing-partition") == 1 and len(b3) == 41
    assert all(r.params["keep_topics"] for r in b3 if r.kind == "alo-kill")
    assert all(r.params["mode"] == "alo" for r in b3 if r.kind == "alo-kill")
    assert all(r.params["mode"] == "eos" for r in b3 if r.kind == "eos-fault")


def test_run_ids_are_unique_and_safe_as_directory_names() -> None:
    ids = [r.id for r in matrix()]
    assert len(ids) == len(set(ids))
    assert all(i.replace("-", "").replace("_", "").isalnum() for i in ids)


def test_no_planned_run_claims_to_be_runnable_where_v1_tooling_cannot_do_it() -> None:
    """The v1 tools lack these options (see `needs`): the driver says so instead of guessing."""
    for r in matrix():
        assert r.needs, f"{r.id}: an empty `needs` claims the v1 tooling already does this"
        assert r.command is None


def test_the_matrix_takes_the_pacing_values_from_the_caller() -> None:
    b1 = [r for r in matrix(rate=1000.0, speedup=720.0) if r.experiment == "P2-E-B1"]
    values = {(r.params["pacing"]["mode"], r.params["pacing"]["value"]) for r in b1}
    assert values == {("rate", 1000.0), ("speedup", 720.0)}


def test_a_poll_timeout_is_required_to_build_a_matrix() -> None:
    with pytest.raises(TypeError):
        rb.build_matrix()  # type: ignore[call-arg]
    with pytest.raises(ValueError, match="poll_timeout"):
        rb.build_matrix(poll_timeout_s=0)


# --- the command line ---------------------------------------------------------------------------


def test_dry_run_prints_the_matrix_and_touches_nothing(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    code = rb.main(
        ["--dry-run", "--poll-timeout", "0.05", "--results-dir", str(tmp_path), "--json"]
    )
    assert code == 0
    doc = json.loads(capsys.readouterr().out)
    assert doc["poll_timeout_s"] == 0.05
    assert len(doc["runs"]) == 12 + 41
    assert list(tmp_path.iterdir()) == []  # nothing written


def test_dry_run_flags_which_runs_have_a_sealed_prediction(tmp_path: Path) -> None:
    seal(tmp_path / "b1-ooo120-rate-r1")
    rows = rb.plan_status(matrix(), tmp_path, started_at=T0 + 3600)
    by_id = {r["id"]: r for r in rows}
    assert by_id["b1-ooo120-rate-r1"]["prediction"] == "sealed"
    assert by_id["b1-ooo0-rate-r1"]["prediction"] == "missing"


def test_a_real_run_without_a_prediction_exits_before_doing_anything(tmp_path: Path) -> None:
    called: list[Any] = []
    code = rb.main(
        ["--run", "b1-ooo120-rate-r1", "--poll-timeout", "0.05", "--results-dir", str(tmp_path)],
        executor=lambda spec: called.append(spec),
    )
    assert code == 2 and called == []
    assert list(tmp_path.rglob("*")) == []  # not even a run directory


def test_a_sealed_run_whose_tooling_is_missing_is_refused_and_says_what_is_missing(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    seal(tmp_path / "b1-ooo120-rate-r1", hashed_at=1.0)
    called: list[Any] = []
    code = rb.main(
        ["--run", "b1-ooo120-rate-r1", "--poll-timeout", "0.05", "--results-dir", str(tmp_path)],
        executor=lambda spec: called.append(spec),
    )
    assert code == 3 and called == []
    assert "ooo" in capsys.readouterr().err
    assert not (tmp_path / "b1-ooo120-rate-r1" / rb.STARTED).exists()


def test_a_sealed_run_with_a_command_starts_and_leaves_a_start_record(tmp_path: Path) -> None:
    seal(tmp_path / "x", hashed_at=1.0)
    spec = rb.RunSpec("x", "P2-E-B1", "test", {"poll_timeout_s": 0.05}, [], "tool", ("echo",))
    ran: list[Any] = []
    rb.start_run(spec, tmp_path, executor=lambda s: ran.append(s.id) or 0, started_at=T0)
    started = json.loads((tmp_path / "x" / rb.STARTED).read_text())
    assert ran == ["x"] and started["started_at"] == T0
    assert started["prediction_sha256"] == hashlib.sha256(b'{"predicted_p50_ms": 123}').hexdigest()
    assert started["params"]["poll_timeout_s"] == 0.05


def test_seal_hashes_an_existing_prediction_and_refuses_to_invent_one(tmp_path: Path) -> None:
    assert rb.main(["seal", "--run", "r1", "--results-dir", str(tmp_path)]) == 2  # nothing to seal
    (tmp_path / "r1").mkdir()
    (tmp_path / "r1" / "prediction.json").write_text('{"p": 1}')
    assert rb.main(["seal", "--run", "r1", "--results-dir", str(tmp_path)]) == 0
    side = (tmp_path / "r1" / "prediction.json.sha256").read_text().split()[0]
    assert side == hashlib.sha256(b'{"p": 1}').hexdigest()
    assert rb.main(["seal", "--run", "r1", "--results-dir", str(tmp_path)]) == 2  # no re-seal
