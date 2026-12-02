"""AWS Glue 5.1 entrypoint: runs one of the batch jobs with the Glue runtime settings.

    glue_entry.py --job csv_to_iceberg|features [job arguments...]

The jobs are the same code that runs locally (D23); this file only switches `AML_RUNTIME` to
`glue` before they start and passes the rest of the command line on. Glue adds `--JOB_NAME` to the
arguments; it is dropped here. Any other Glue-added argument would reach the job's parser and be
rejected: not seen yet because nothing has run on Glue (check the first run's argument list).

What a Glue job definition must supply (not done here: M09 Terraform, `cloud-glue-run`):
  * `--conf` with the Iceberg catalog: `common.catalog_confs("glue", "s3://<bucket>/warehouse")`
    gives the keys and values (the catalog is static, it cannot be set from inside the script);
  * `--datalake-formats iceberg`, so Glue puts its own Iceberg jars on the classpath (Glue 5.1
    ships Iceberg 1.10.0, local Spark uses 1.12.0: same table format, different library patch);
  * the repo's code (`--extra-py-files`, a zip) and the data files it reads (`spec.yaml`,
    `fx_rates.yaml`, `feature_names_v1.txt`, `bank_a.yaml`) as `--extra-files`: Glue copies them to
    the driver's working directory, where `features/config_path.py` finds them (a worker falls back
    to the copy inside the zip; `$AML_CONFIG_DIR` overrides both);
  * `AML_GIT_SHA` in the job's environment, since a zip has no git history (without it the result
    JSON says `git_sha: unknown`, `git_dirty: null`);
  * `--results-dir s3://<bucket>/results`: the result JSON is uploaded there (a path also works).
Status: written and unit-tested for argument handling; it has not run on AWS.
"""

import argparse
import importlib
import os
import sys

JOBS = {
    "csv_to_iceberg": "batch.spark.csv_to_iceberg",
    "features": "batch.spark.features",
}


def main(argv: list[str] | None = None) -> None:
    argv = list(sys.argv[1:] if argv is None else argv)
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--job", required=True, choices=sorted(JOBS))
    parser.add_argument("--JOB_NAME", help="added by Glue; unused")
    args, rest = parser.parse_known_args(argv)
    os.environ["AML_RUNTIME"] = "glue"
    os.environ.setdefault("AML_CATALOG", "glue")
    importlib.import_module(JOBS[args.job]).main(rest)


if __name__ == "__main__":
    main()
