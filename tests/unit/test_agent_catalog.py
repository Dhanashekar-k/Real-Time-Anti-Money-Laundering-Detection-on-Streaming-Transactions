"""The draft worker reads the lake through Glue on EKS (M14): the catalog's properties, offline."""

import pytest

from services.agent import evidence

pytestmark = pytest.mark.unit


def test_glue_properties_use_the_pods_region_and_fsspec() -> None:
    props = evidence.glue_catalog_properties({"AWS_REGION": "us-east-2"})
    assert props == {
        "type": "glue",
        "glue.region": "us-east-2",
        "s3.region": "us-east-2",
        "py-io-impl": "pyiceberg.io.fsspec.FsspecFileIO",
    }


def test_glue_properties_name_no_credential_and_no_profile() -> None:
    """Pod Identity supplies the credentials; nothing here could hold a key."""
    props = evidence.glue_catalog_properties({"AWS_REGION": "us-east-2", "AWS_PROFILE": "x"})
    assert not [k for k in props if "profile" in k or "key" in k or "secret" in k]


def test_the_default_is_the_local_jdbc_catalog(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("AML_CATALOG", raising=False)
    seen = {}

    class FakeSql:
        def __init__(self, name: str, **kw: str) -> None:
            seen.update(kw)

        def load_table(self, name: str) -> str:
            return name

    import pyiceberg.catalog.sql as sql

    monkeypatch.setattr(sql, "SqlCatalog", FakeSql)
    assert evidence.open_lake_table("hi_small") == "aml_hi_small.raw_transactions"
    assert seen["uri"].startswith("postgresql+psycopg2://") and seen["warehouse"].startswith(
        "file://"
    )


def test_a_pod_can_name_the_catalog_database_and_the_warehouse(monkeypatch) -> None:
    monkeypatch.delenv("AML_CATALOG", raising=False)
    monkeypatch.setenv("AML_ICEBERG_URI", "postgresql+psycopg2://u:p@host.docker.internal:5432/c")
    monkeypatch.setenv("AML_WAREHOUSE", "file:///warehouse")
    seen = {}

    class FakeSql:
        def __init__(self, name: str, **kw: str) -> None:
            seen.update(kw)

        def load_table(self, name: str) -> str:
            return name

    import pyiceberg.catalog.sql as sql

    monkeypatch.setattr(sql, "SqlCatalog", FakeSql)
    evidence.open_lake_table("hi_small")
    assert seen == {
        "uri": "postgresql+psycopg2://u:p@host.docker.internal:5432/c",
        "warehouse": "file:///warehouse",
    }
