"""Score every row of a features table with one or two boosters, as a Processing entry point.

M12 step 5 (D90, D93). Runs INSIDE the container, started by `ops/sagemaker_job.py score`:

    python score.py --models-dir DIR --out DIR \
        [--table aml_hi_large.features_tx | --local-glob 'x/*.parquet'] [--shard I/N]

`--models-dir` holds one sub-directory per model (D93: `L`, the local champion, and `S`, the
SageMaker-trained model), each with `aml-xgb.ubj` and the training `report.json`. Every row is
scored by every model in ONE pass over the table: the columns are `score_<name>`.

It reads `tx_id` and the model's feature columns of `features_tx` (the table the Glue job wrote:
85 features and ids, no label, no split, no bank) and writes one Parquet file per input file with
`(tx_id, score_<name> float32 ..., r5_alert bool)`. R5 is the rules baseline's fifth rule,
`r_returned_funds_24h == 1`, a column of the same table (`ml/rules_baseline.py` `_r5`).
Nothing else is read: not `raw_transactions`, no label, no split. Labels are joined only in the
evaluation step, on the laptop (`eval/m12_cross_eval.py`).

The input files come from the Iceberg table's current snapshot through the Glue catalog
(`pyiceberg`), or from `--local-glob` for a local dry run. With several instances, file i goes to
instance `i mod N` (sorted by path); `resourceconfig.json` says which instance this is.
"""

from __future__ import annotations

import argparse
import glob
import json
import os
import time
from pathlib import Path
from typing import Any

import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq
import xgboost as xgb

BATCH_ROWS = 250_000
RESOURCE_CONFIG = Path("/opt/ml/config/resourceconfig.json")
ID = "tx_id"
R5_COLUMN = "r_returned_funds_24h"


def shard_of(host_config: dict[str, Any]) -> tuple[int, int]:
    hosts = sorted(host_config["hosts"])
    return hosts.index(host_config["current_host"]), len(hosts)


def my_files(files: list[str], index: int, count: int) -> list[str]:
    """File i of the path-sorted list goes to instance i mod count."""
    return [f for i, f in enumerate(sorted(files)) if i % count == index]


def iceberg_files(table_name: str, region: str) -> tuple[list[str], int | None]:
    """The data files of the table's current snapshot, and its recorded row count."""
    from pyiceberg.catalog import load_catalog

    catalog = load_catalog("glue", **{"type": "glue", "glue.region": region})
    table = catalog.load_table(table_name)
    files = [task.file.file_path for task in table.scan().plan_files()]
    snap = table.current_snapshot()
    total = None
    if snap is not None and snap.summary is not None:
        raw = snap.summary.additional_properties.get("total-records")
        total = int(raw) if raw is not None else None
    return files, total


def matrix(batch: pa.RecordBatch, names: list[str]) -> np.ndarray:
    """float32 features, NaN for null, columns in the model's order."""
    x = np.empty((batch.num_rows, len(names)), dtype=np.float32)
    for j, name in enumerate(names):
        x[:, j] = batch.column(batch.schema.get_field_index(name)).to_numpy(zero_copy_only=False)
    return x


def load_models(models_dir: Path) -> tuple[dict[str, tuple[xgb.Booster, int]], list[str]]:
    """{name: (booster, best_iteration)} for every sub-directory, and the shared feature list."""
    models: dict[str, tuple[xgb.Booster, int]] = {}
    names: list[str] | None = None
    for sub in sorted(p for p in models_dir.iterdir() if (p / "aml-xgb.ubj").is_file()):
        report = json.loads((sub / "report.json").read_text())
        if names is not None and report["features"] != names:
            raise RuntimeError(f"model {sub.name} has a different feature list")
        names = report["features"]
        booster = xgb.Booster()
        booster.load_model(sub / "aml-xgb.ubj")
        models[sub.name] = (booster, int(report["best_iteration"]))
    if not models or names is None:
        raise FileNotFoundError(f"no model sub-directory in {models_dir}")
    return models, names


def score_batch(
    models: dict[str, tuple[xgb.Booster, int]], batch: pa.RecordBatch, names: list[str]
) -> pa.Table:
    dmatrix = xgb.DMatrix(matrix(batch, names), feature_names=names)
    cols: dict[str, Any] = {ID: batch.column(batch.schema.get_field_index(ID))}
    for name, (booster, best) in models.items():
        scores = booster.predict(dmatrix, iteration_range=(0, best + 1)).astype(np.float32)
        cols[f"score_{name}"] = pa.array(scores, type=pa.float32())
    r5 = batch.column(batch.schema.get_field_index(R5_COLUMN)).to_numpy(zero_copy_only=False)
    cols["r5_alert"] = pa.array(np.asarray(r5, dtype=np.float64) == 1.0, type=pa.bool_())
    return pa.table(cols)


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    p.add_argument("--models-dir", type=Path, required=True, help="one sub-directory per model")
    p.add_argument("--out", type=Path, required=True)
    p.add_argument("--table", default="aml_hi_large.features_tx")
    p.add_argument("--region", default=os.environ.get("AWS_REGION", "us-east-2"))
    p.add_argument("--local-glob", help="score local Parquet files instead of an Iceberg table")
    p.add_argument("--shard", help="I/N for a local run; on SageMaker resourceconfig.json decides")
    p.add_argument("--max-files", type=int, help="only the first N files of this shard (a trial)")
    args = p.parse_args(argv)

    models, names = load_models(args.models_dir)
    if args.shard:
        index, count = (int(v) for v in args.shard.split("/"))
        host = f"local-{index}"
    elif RESOURCE_CONFIG.is_file():
        index, count = shard_of(json.loads(RESOURCE_CONFIG.read_text()))
        host = json.loads(RESOURCE_CONFIG.read_text())["current_host"]
    else:
        index, count, host = 0, 1, "local"

    expected_rows: int | None = None
    if args.local_glob:
        files = sorted(glob.glob(args.local_glob))
    else:
        files, expected_rows = iceberg_files(args.table, args.region)
    mine = my_files(files, index, count)
    if args.max_files:
        mine = mine[: args.max_files]
    print(f"{host}: xgboost {xgb.__version__}; {len(files)} input files, {len(mine)} are mine")

    args.out.mkdir(parents=True, exist_ok=True)
    columns = [ID, *names]
    t0, rows = time.perf_counter(), 0
    for n, path in enumerate(mine):
        if path.startswith("s3://"):
            from pyarrow import fs

            filesystem, key = fs.FileSystem.from_uri(path)
            source = filesystem.open_input_file(key)
        else:
            source = path
        pf = pq.ParquetFile(source)
        parts = [
            score_batch(models, b, names)
            for b in pf.iter_batches(
                batch_size=BATCH_ROWS, columns=list(dict.fromkeys([*columns, R5_COLUMN]))
            )  # fmt: skip
        ]
        table = pa.concat_tables(parts)
        rows += table.num_rows
        pq.write_table(table, args.out / f"scores-{host}-{n:05d}.parquet", compression="zstd")
        if n % 10 == 0:
            rate = rows / max(time.perf_counter() - t0, 1e-9)
            print(
                f"{host}: file {n + 1}/{len(mine)}, {rows:,} rows, {rate:,.0f} rows/s", flush=True
            )
    seconds = time.perf_counter() - t0
    summary = {
        "host": host,
        "shard": f"{index}/{count}",
        "files_total": len(files),
        "files_scored": len(mine),
        "rows_scored": rows,
        "table_rows_recorded": expected_rows,
        "seconds": round(seconds, 1),
        "xgboost": xgb.__version__,
        "models": {name: {"best_iteration": best} for name, (_, best) in models.items()},
    }
    (args.out / f"done-{host}.json").write_text(json.dumps(summary, indent=2))
    print(json.dumps(summary))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
