# Replayer image (M9 Part B): reads the Iceberg table `aml_<ds>.raw_transactions` and publishes the
# two banks' native records to `bank_a.raw` / `bank_b.raw` (stream/replayer/replayer.py).
# Build context = repository root. Cloud build (linux/amd64, CLAUDE.md rule 10):
#   docker buildx build --platform linux/amd64 --build-arg GIT_SHA=<sha> \
#     -f infra/docker/replayer/Dockerfile -t replayer:<sha> --load .
#
# Run:  python -m stream.replayer.replayer --ds hi_small --speedup 20000 --bank A
#       (CMD is the module alone, which exits 2 asking for a pacing flag; Kubernetes Jobs pass the
#       real arguments, one Job per bank)
# Env:  AML_KAFKA_BROKERS (default localhost:19092), AML_SCHEMA_REGISTRY, AML_GIT_SHA (set below).
# Metrics: none (a batch Job; the result is results/M03/<ds>/replay_<run>.json under /app/results,
#          or --out-dir).
#
# OPEN ISSUE, see the M9 hand-off report: replayer.main() imports batch.spark.common (so pyspark is
# installed here, +~300 MB, with no JVM; only the module import needs it) and reads the table through
# a PyIceberg SqlCatalog with a HARD-CODED Postgres URI (localhost:5432/iceberg_catalog, password
# AML_PG_PASSWORD) and a file:// warehouse under $AML_DATA_ROOT. It cannot read the S3/Glue tables the
# Glue jobs wrote: no --catalog/--warehouse option, and boto3 is not in uv.lock. The image holds the
# code as it is; data access in a cluster needs a code change first.
FROM python:3.11.15-slim-bookworm

ARG GIT_SHA=unknown
LABEL org.opencontainers.image.revision=$GIT_SHA \
      org.opencontainers.image.title=replayer

COPY --from=ghcr.io/astral-sh/uv:0.10.8 /uv /usr/local/bin/uv

ENV UV_COMPILE_BYTECODE=1 \
    UV_NO_CACHE=1 \
    UV_LINK_MODE=copy \
    UV_PYTHON_DOWNLOADS=never \
    PYTHONUNBUFFERED=1
WORKDIR /app

# kafka: confluent-kafka + fastavro; lake: pyiceberg[sql-postgres,pyarrow] + duckdb; spark: pyspark
# (imported by batch/spark/common.py); connector: pyyaml, which features/money.py imports.
COPY pyproject.toml uv.lock ./
RUN uv sync --frozen --no-install-project \
    --only-group kafka --only-group lake --only-group spark --only-group connector

COPY features/ features/
COPY batch/__init__.py batch/
COPY batch/spark/__init__.py batch/spark/common.py batch/spark/
COPY stream/__init__.py stream/settings.py stream/
COPY stream/replayer/ stream/replayer/

# Files keep their host mode (spec.yaml is 0600), which the non-root user could not read.
# /app/results is where replayer.py writes its record by default (ROOT/results/M03/<ds>).
RUN chmod -R a+rX /app/features /app/batch /app/stream \
    && mkdir -p /app/results && chmod 0777 /app/results
ENV PATH="/app/.venv/bin:$PATH" \
    AML_GIT_SHA=$GIT_SHA
RUN useradd --system --uid 10001 aml
USER aml
CMD ["python", "-m", "stream.replayer.replayer"]
