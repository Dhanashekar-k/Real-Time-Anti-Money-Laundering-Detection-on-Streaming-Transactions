"""Where the replayer reads `aml_<ds>.raw_transactions` from (M09 Part B).

Two settings, one table name:

  jdbc   the Iceberg catalog in Postgres (database `iceberg_catalog`) and a file:// warehouse. What
         `make replay` and the kind rehearsal use; the table was written by `make iceberg`.
  glue   the AWS Glue Data Catalog and the S3 warehouse the Glue job wrote. What the EKS Jobs and
         `make cloud-replayer-readcheck` use. Credentials come from the default chain: EKS Pod
         Identity in a Pod, the AWS_PROFILE on a laptop. Files are read through fsspec/s3fs
         (botocore refreshes expiring credentials during a long replay; PyArrow's own S3 client is
         not used because it is not known to read Pod Identity credentials).

The choice is `--catalog` (or AML_CATALOG, the same variable and values as batch/spark/common.py);
`--warehouse` / AML_WAREHOUSE overrides the jdbc warehouse and `AML_ICEBERG_URI` the jdbc catalog's
database URL (a Pod reaches the laptop's Postgres through host.docker.internal in kind).

This module imports neither Spark nor boto3 at import time: `load_raw_table` imports PyIceberg.
"""

from __future__ import annotations

import os
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from typing import Any

CATALOG_KINDS = ("jdbc", "glue")
DEFAULT_REGION = "us-east-2"
CATALOG_NAME = "lake"
FSSPEC_FILE_IO = "pyiceberg.io.fsspec.FsspecFileIO"


@dataclass(frozen=True)
class CatalogSettings:
    kind: str = "jdbc"
    warehouse: str | None = None  # jdbc: file:// URI of the warehouse
    uri: str | None = None  # jdbc: SQLAlchemy URL of the catalog database
    region: str = DEFAULT_REGION  # glue
    profile: str | None = None  # glue: a named AWS profile (a laptop); None = the default chain


def settings_from(
    kind: str | None = None,
    *,
    warehouse: str | None = None,
    env: Mapping[str, str] | None = None,
) -> CatalogSettings:
    """CLI values win over the environment; the default is the jdbc catalog (today's behaviour)."""
    env = os.environ if env is None else env
    chosen = kind or env.get("AML_CATALOG") or "jdbc"
    if chosen not in CATALOG_KINDS:
        raise ValueError(f"catalog must be one of {CATALOG_KINDS}, got {chosen!r}")
    return CatalogSettings(
        kind=chosen,
        warehouse=warehouse or env.get("AML_WAREHOUSE") or None,
        uri=env.get("AML_ICEBERG_URI") or None,
        region=env.get("AWS_REGION") or env.get("AWS_DEFAULT_REGION") or DEFAULT_REGION,
        profile=env.get("AWS_PROFILE") or None,
    )


def catalog_properties(
    settings: CatalogSettings,
    *,
    default_uri: Callable[[], str],
    default_warehouse: Callable[[], str],
) -> dict[str, str]:
    """PyIceberg `load_catalog` properties for the setting. The defaults are callables so that the
    glue setting never touches the Spark helper that supplies them."""
    if settings.kind == "jdbc":
        return {
            "type": "sql",
            "uri": settings.uri or default_uri(),
            "warehouse": settings.warehouse or default_warehouse(),
        }
    props = {
        "type": "glue",
        "glue.region": settings.region,
        "s3.region": settings.region,
        "py-io-impl": FSSPEC_FILE_IO,
    }
    if settings.profile:
        props["glue.profile-name"] = settings.profile
        props["s3.profile-name"] = settings.profile
    return props


def jdbc_defaults() -> tuple[Callable[[], str], Callable[[], str]]:
    """(catalog URL, warehouse URI) of a local run: Postgres on localhost and the SSD warehouse."""
    from batch.spark import common

    return common.pyiceberg_uri, lambda: f"file://{common.WAREHOUSE}"


def load_raw_table(
    ds: str,
    settings: CatalogSettings,
    *,
    loader: Callable[..., Any] | None = None,
    defaults: tuple[Callable[[], str], Callable[[], str]] | None = None,
) -> Any:
    """The Iceberg table `aml_<ds>.raw_transactions` through the chosen catalog."""
    if loader is None:
        from pyiceberg.catalog import load_catalog

        loader = load_catalog
    if settings.kind == "jdbc":
        default_uri, default_warehouse = defaults or jdbc_defaults()
    else:
        default_uri = default_warehouse = lambda: ""  # noqa: E731 - never called for glue
    props = catalog_properties(
        settings, default_uri=default_uri, default_warehouse=default_warehouse
    )
    return loader(CATALOG_NAME, **props).load_table(f"aml_{ds}.raw_transactions")
