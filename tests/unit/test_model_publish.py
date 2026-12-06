"""The pure parts of ops/model_publish.py: which rows move, the SQL that loads them, the hash
comparison, and the refusals that happen before anything is written."""

import json

import pytest

from ops import model_publish as mp

pytestmark = pytest.mark.unit

RUN = "2cace4e7524243f7abb59412095f8a57"
MODEL = "m-ac44a09deb764a18986be083348b02ef"


def _facts(champion: str) -> dict:
    return {
        "run_id": RUN, "champion_version": champion, "model_ids": [MODEL],
        "experiment_id": "1", "revision": "r",
    }  # fmt: skip


def _plan():
    return mp.row_plan(
        run_id=RUN, model_id=MODEL, experiment_id="1", name="aml-xgb", version="3", alias="champion"
    )


def test_the_plan_moves_one_model_and_parents_come_first() -> None:
    tables = [t for t, _, _ in _plan()]
    assert tables.index("experiments") < tables.index("runs") < tables.index("params")
    assert tables.index("logged_models") < tables.index("logged_model_params")
    assert (
        tables.index("registered_models")
        < tables.index("model_versions")
        < tables.index("registered_model_aliases")
    )
    assert all(p for _, _, p in _plan())  # every set is keyed: nothing copies a whole table


def test_the_load_script_is_one_transaction_that_replaces_then_copies() -> None:
    plan = _plan()
    script = mp.load_script(plan, {"runs": f"{RUN}\tx\n", "params": f"{RUN}\tk\tv\n"})
    lines = script.splitlines()
    assert lines[0] == "BEGIN;" and lines[-1] == "COMMIT;"
    first_copy = next(i for i, ln in enumerate(lines) if ln.startswith("COPY"))
    deletes = [i for i, ln in enumerate(lines) if ln.startswith("DELETE")]
    assert deletes and max(deletes) < first_copy  # all deletes before the first load
    # children go before parents on delete
    assert lines.index(
        next(ln for ln in lines if ln.startswith("DELETE FROM params"))
    ) < lines.index(next(ln for ln in lines if ln.startswith("DELETE FROM runs")))
    assert "COPY runs FROM stdin;" in lines and "\\." in lines
    assert f"DELETE FROM runs WHERE run_uuid = '{RUN}';" in lines
    assert "DELETE FROM model_versions WHERE name = 'aml-xgb' AND version = 3;" in lines
    assert "setval" in script


def test_a_quote_in_a_key_is_escaped() -> None:
    assert mp._literal("name = %s", ("it's",)) == "name = 'it''s'"


def test_compare_hashes_reports_missing_extra_and_changed_files() -> None:
    a = {"MLmodel": "1", "model.xgb": "2"}
    assert mp.compare_hashes(a, dict(a), "model") == []
    bad = mp.compare_hashes(a, {"model.xgb": "3", "extra": "4"}, "model")
    assert any("MLmodel did not arrive" in b for b in bad)
    assert any("model.xgb differs" in b for b in bad)
    assert any("extra is extra" in b for b in bad)


def test_hash_tree_hashes_every_file(tmp_path) -> None:
    (tmp_path / "a").mkdir()
    (tmp_path / "a" / "x.bin").write_bytes(b"abc")
    (tmp_path / "y").write_bytes(b"")
    h = mp.hash_tree(tmp_path)
    assert h["a/x.bin"] == mp.sha256_bytes(b"abc") and h["y"] == mp.sha256_bytes(b"")


def test_the_attestation_must_name_the_version_and_a_run() -> None:
    att = {"versions": [{"model_version": "3", "run_id": RUN}]}
    assert mp.attested_run(att, "3") == RUN
    with pytest.raises(mp.PublishError, match="does not attest"):
        mp.attested_run(att, "5")
    with pytest.raises(mp.PublishError, match="no run id"):
        mp.attested_run({"versions": [{"model_version": "3"}]}, "3")


def test_a_missing_attestation_is_refused_with_the_way_to_get_one(tmp_path) -> None:
    with pytest.raises(mp.PublishError, match="provenance_accepted.yaml"):
        mp.publish("kind", "3", tmp_path / "attestation.json", tmp_path)


def test_publish_refuses_when_the_attested_run_is_not_the_local_champions(
    monkeypatch, tmp_path
) -> None:
    att = tmp_path / "attestation.json"
    att.write_text(json.dumps({"versions": [{"model_version": "3", "run_id": "other"}]}))
    monkeypatch.setattr(
        mp, "_local_facts",
        lambda v: _facts("3"),
    )  # fmt: skip
    monkeypatch.setattr(
        mp, "_port_forward", lambda *a: pytest.fail("nothing may be forwarded or written")
    )
    with pytest.raises(mp.PublishError, match="names run other"):
        mp.publish("kind", "3", att, tmp_path)
    att.write_text(json.dumps({"versions": [{"model_version": "3", "run_id": RUN}]}))
    monkeypatch.setattr(
        mp, "_local_facts",
        lambda v: _facts("5"),
    )  # fmt: skip
    with pytest.raises(mp.PublishError, match="alias champion is v5"):
        mp.publish("kind", "3", att, tmp_path)


def test_the_record_goes_to_this_sessions_directory_never_over_session_as(
    monkeypatch, tmp_path
) -> None:
    """M15: the EKS publish used to write results/M09/model_publish_eks.json, Session A's file."""
    assert mp.RECORD_DIR == mp.ROOT / "results" / "M14"
    seen = []
    monkeypatch.setattr(mp, "publish", lambda *a: seen.append(a[3]))
    assert mp.main(["--target", "eks"]) == 0
    assert mp.main(["--target", "eks", "--out-dir", str(tmp_path)]) == 0
    assert seen == [mp.RECORD_DIR, tmp_path]
    assert mp.ROOT / "results" / "M09" not in seen
