"""AWS Glue 5.1 entrypoint: runs one of the batch jobs with the Glue runtime settings.

    glue_entry.py --job csv_to_iceberg|features [job arguments...]

The jobs are the same code that runs locally (D23); this file switches `AML_RUNTIME` to `glue` and
hands the job an explicit argument list. Glue puts its own arguments on the command line next to
ours (seen on the first run: `--JOB_ID`, `--JOB_RUN_ID`, `--internal-lib-urls` (a presigned URL),
`--glue-di-packages-correlation-ids`, `--tenant-internal`, and `--JOB_NAME`), and the jobs' parsers
reject any argument they do not know. So only the options each job takes (`JOB_OPTIONS`) are picked
out of the command line and everything else is ignored; the names of the ignored ones are logged
(never their values: one is a signed URL). The same job code keeps its own argparse for local runs.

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
Status: unit-tested for argument handling, including the arguments Glue added on its first run;
the first run failed before this fix (argparse rejected them), so nothing has completed on Glue.
"""

import argparse
import importlib
import os
import sys

JOBS = {
    "csv_to_iceberg": "batch.spark.csv_to_iceberg",
    "features": "batch.spark.features",
}


# The options each job's own parser takes (`--name value`). Anything else on the command line is
# Glue's or the job definition's, and is not passed on.
JOB_OPTIONS = {
    "csv_to_iceberg": ("ds", "trans", "namespace", "warehouse", "catalog", "results-dir"),
    "features": (
        "ds",
        "namespace",
        "warehouse",
        "catalog",
        "results-dir",
        "hot-legs",
        "slice-days",
    ),
}


def job_arguments(job: str, argv: list[str]) -> tuple[list[str], list[str]]:
    """(the argument list for the job, the names of the arguments left out) from a command line
    that also carries Glue's own arguments. Values are kept exactly as given."""
    parser = argparse.ArgumentParser(add_help=False, allow_abbrev=False)
    for name in JOB_OPTIONS[job]:
        parser.add_argument(f"--{name}", dest=name.replace("-", "_"))
    known, rest = parser.parse_known_args(argv)
    explicit: list[str] = []
    for name in JOB_OPTIONS[job]:
        value = getattr(known, name.replace("-", "_"), None)
        if value is not None:
            explicit += [f"--{name}", value]
    ignored = [tok for tok in rest if tok.startswith("--")]
    return explicit, ignored


def main(argv: list[str] | None = None) -> None:
    argv = list(sys.argv[1:] if argv is None else argv)
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0], allow_abbrev=False)
    parser.add_argument("--job", required=True, choices=sorted(JOBS))
    args, _ = parser.parse_known_args(argv)
    job_argv, ignored = job_arguments(args.job, argv)
    print(
        f"glue_entry: job {args.job}, passing {job_argv}; ignoring Glue/other arguments {ignored}"
    )
    os.environ["AML_RUNTIME"] = "glue"
    os.environ.setdefault("AML_CATALOG", "glue")
    importlib.import_module(JOBS[args.job]).main(job_argv)


if __name__ == "__main__":
    main()
