# Drift monitor image (M14): services/drift, consumer group `drift` on tx.features and tx.scores.
# Build context = repository root. Cloud build (linux/amd64, CLAUDE.md rule 10):
#   docker buildx build --platform linux/amd64 --build-arg GIT_SHA=<sha> \
#     -f infra/docker/drift/Dockerfile -t drift:<sha> --load .
#
# Run:  python -m services.drift.main --ds hi_small --metrics-port 9103      (the Pod's `args`)
# Env:  AML_KAFKA_BROKERS, AML_SCHEMA_REGISTRY, AML_METRICS_ADDR, AML_DB_*, AML_SERVICE_DB_PASSWORD
# It never retrains (D85) and reads no label. The baseline of the serving model is the file
# results/M02/<ds>/baseline_dist.json (and results/M08/<ds>/drift_alert_rate_baseline.json): they are
# COPIED from the commit the image is built from, so the image is the baseline's version.
# Day files go to /app/results/M08/drift (an emptyDir in the Pod; they do not outlive it).
# OPEN, as the replayer's (D82): services/drift/main.py imports batch.spark.common (provenance), so
# pyspark is installed with no JVM; only the module import needs it.
FROM python:3.11.15-slim-bookworm

ARG GIT_SHA=unknown
LABEL org.opencontainers.image.revision=$GIT_SHA \
      org.opencontainers.image.title=drift

COPY --from=ghcr.io/astral-sh/uv:0.10.8 /uv /usr/local/bin/uv

ENV UV_COMPILE_BYTECODE=1 \
    UV_NO_CACHE=1 \
    UV_LINK_MODE=copy \
    UV_PYTHON_DOWNLOADS=never \
    PYTHONUNBUFFERED=1
WORKDIR /app

# kafka: confluent-kafka + fastavro; svc: psycopg[pool], prometheus-client; connector: pyyaml;
# spark: pyspark (batch/spark/common.py); drift: numpy.
COPY pyproject.toml uv.lock ./
RUN uv sync --frozen --no-install-project \
    --only-group kafka --only-group svc --only-group connector --only-group spark --only-group drift

COPY features/ features/
COPY contracts/score.avsc contracts/feature_vector.avsc contracts/
COPY config/thresholds_hi_small.yaml config/drift_rule_exclusions.yaml config/
COPY results/M02/hi_small/baseline_dist.json results/M02/hi_small/
COPY results/M08/hi_small/drift_alert_rate_baseline.json results/M08/hi_small/
COPY batch/__init__.py batch/
COPY batch/spark/__init__.py batch/spark/common.py batch/spark/
COPY stream/__init__.py stream/settings.py stream/
COPY services/__init__.py services/
COPY services/common/ services/common/
COPY services/drift/ services/drift/

# Files keep their host mode (spec.yaml is 0600), which the non-root user could not read.
RUN chmod -R a+rX /app/features /app/contracts /app/config /app/results /app/batch /app/stream /app/services \
    && mkdir -p /app/results/M08/drift && chmod 0777 /app/results/M08/drift
ENV PATH="/app/.venv/bin:$PATH" \
    AML_GIT_SHA=$GIT_SHA
RUN useradd --system --uid 10001 aml
USER aml
CMD ["python", "-m", "services.drift.main"]
