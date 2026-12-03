"""The replayer's two catalog settings (jdbc = Postgres + file:// warehouse, glue = Glue + S3) and
the read check. PyIceberg is replaced by a recording loader; nothing here touches AWS, Postgres or
the SSD."""

from typing import Any

import pyarrow as pa
import pytest

from stream.replayer import catalog as cat
from stream.replayer import readcheck, replayer
from stream.replayer.columns import SELECTED_FIELDS
from tests.unit.test_replayer import D1, _row, _table
from tests.unit.test_replayer import FakeTable as _Fake

pytestmark = pytest.mark.unit

DEFAULTS = (
    lambda: "postgresql+psycopg2://u:p@localhost:5432/iceberg_catalog",
    lambda: "file:///wh",
)


class FakeTable(_Fake):
    """The replayer test's fake plus the unfiltered one-column scan that `_table_bounds` makes."""

    def scan(self, row_filter: str | None = None, selected_fields: tuple[str, ...] = ()) -> Any:
        if row_filter is None:
            picked = self.table.select(list(selected_fields))
            return type("Scan", (), {"to_arrow": staticmethod(lambda: picked)})()
        return super().scan(row_filter, selected_fields)


class Recorder:
    def __init__(self) -> None:
        self.calls: list[tuple[str, dict[str, str]]] = []
        self.loaded: list[str] = []

    def __call__(self, name: str, **props: str) -> "Recorder":
        self.calls.append((name, props))
        return self

    def load_table(self, ident: str) -> str:
        self.loaded.append(ident)
        return f"table:{ident}"


def test_default_is_jdbc_with_the_local_postgres_and_file_warehouse() -> None:
    s = cat.settings_from(env={})
    assert s.kind == "jdbc"
    rec = Recorder()
    out = cat.load_raw_table("hi_small", s, loader=rec, defaults=DEFAULTS)
    assert out == "table:aml_hi_small.raw_transactions"
    (name, props) = rec.calls[0]
    assert name == "lake"
    assert props == {
        "type": "sql",
        "uri": "postgresql+psycopg2://u:p@localhost:5432/iceberg_catalog",
        "warehouse": "file:///wh",
    }


def test_jdbc_uri_and_warehouse_can_be_overridden_for_kind() -> None:
    env = {
        "AML_ICEBERG_URI": "postgresql+psycopg2://x@host.docker.internal/ic",
        "AML_WAREHOUSE": "file:///w",
    }
    rec = Recorder()
    cat.load_raw_table("hi_small", cat.settings_from(env=env), loader=rec, defaults=DEFAULTS)
    assert rec.calls[0][1]["uri"].endswith("host.docker.internal/ic")
    assert rec.calls[0][1]["warehouse"] == "file:///w"
    # the flag beats the variable
    s = cat.settings_from("jdbc", warehouse="file:///flag", env=env)
    assert s.warehouse == "file:///flag"


def test_glue_uses_the_glue_catalog_region_and_fsspec_without_touching_the_jdbc_defaults() -> None:
    def boom() -> str:
        raise AssertionError("the glue setting must not look up Postgres or the SSD")

    rec = Recorder()
    s = cat.settings_from("glue", env={})
    cat.load_raw_table("hi_large", s, loader=rec, defaults=(boom, boom))
    assert rec.loaded == ["aml_hi_large.raw_transactions"]
    props = rec.calls[0][1]
    assert props["type"] == "glue"
    assert props["glue.region"] == props["s3.region"] == "us-east-2"
    assert props["py-io-impl"] == "pyiceberg.io.fsspec.FsspecFileIO"
    assert "uri" not in props and "warehouse" not in props
    assert (
        "glue.profile-name" not in props
    )  # a Pod has no profile: Pod Identity via the default chain


def test_glue_on_a_laptop_names_the_profile() -> None:
    props = cat.catalog_properties(
        cat.settings_from("glue", env={"AWS_PROFILE": "stream-aml", "AWS_REGION": "us-east-2"}),
        default_uri=lambda: "",
        default_warehouse=lambda: "",
    )
    assert props["glue.profile-name"] == props["s3.profile-name"] == "stream-aml"


def test_the_catalog_comes_from_the_flag_then_AML_CATALOG_then_jdbc() -> None:
    assert cat.settings_from(None, env={"AML_CATALOG": "glue"}).kind == "glue"
    assert cat.settings_from("jdbc", env={"AML_CATALOG": "glue"}).kind == "jdbc"
    assert cat.settings_from(env={}).kind == "jdbc"
    with pytest.raises(ValueError, match="catalog must be one of"):
        cat.settings_from("hive", env={})


def _rows(n: int) -> list[dict[str, Any]]:
    return [_row(i, D1 + i * 60_000, "A" if i % 2 else "B") for i in range(1, n + 1)]


def test_main_uses_the_chosen_catalog_and_skips_the_ssd_check_for_glue(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Any
) -> None:
    from batch.spark import common

    seen: list[cat.CatalogSettings] = []

    def fake_load(ds: str, settings: cat.CatalogSettings, **_: Any) -> FakeTable:
        seen.append(settings)
        return FakeTable(_table(_rows(6)))

    monkeypatch.setattr(cat, "load_raw_table", fake_load)
    monkeypatch.setattr(common, "require_data_root", lambda: pytest.fail("glue needs no SSD"))
    monkeypatch.delenv("AML_CATALOG", raising=False)
    rc = replayer.main(["--catalog", "glue", "--asap", "--dry-run", "--out-dir", str(tmp_path)])
    assert rc == 0 and seen[0].kind == "glue"
    assert (list(tmp_path.glob("replay_*.json"))[0]).exists()

    called: list[bool] = []
    monkeypatch.setattr(common, "require_data_root", lambda: called.append(True))
    replayer.main(["--asap", "--dry-run", "--out-dir", str(tmp_path)])
    assert seen[1].kind == "jdbc" and called == [True]


def test_read_check_reads_exactly_n_rows_through_the_replay_path() -> None:
    out = readcheck.read_check(FakeTable(_table(_rows(30))), 10)
    assert out["rows_read"] == 10
    assert sum(out["messages_by_bank"].values()) == 10
    assert out["columns_read"] == list(SELECTED_FIELDS)
    assert out["first_tx_id"].keys() == {"A", "B"}


def test_read_check_fails_when_the_table_has_fewer_rows() -> None:
    with pytest.raises(RuntimeError, match="read 5 rows, expected 10"):
        readcheck.read_check(FakeTable(_table(_rows(5))), 10)


def test_the_record_does_not_carry_the_account_id() -> None:
    doc = {"table_location": "s3://stream-aml-glue-123456789012/warehouse/aml_hi_small/x"}
    out = readcheck.redact(doc)["table_location"]
    assert "123456789012" not in out and "<account-id>" in out


def test_pyarrow_is_importable_here() -> None:  # the FakeTable above is an Arrow table
    assert pa.table({"a": [1]}).num_rows == 1
