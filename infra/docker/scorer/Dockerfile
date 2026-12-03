# Scorer image (M9 Part B): `tx.features` -> `tx.scores` (services/scorer/main.py).
# Build context = repository root. Cloud build (linux/amd64, CLAUDE.md rule 10):
#   docker buildx build --platform linux/amd64 --build-arg GIT_SHA=<sha> \
#     -f infra/docker/scorer/Dockerfile -t scorer:<sha> --load .
#
# Run:  python -m services.scorer.main --metrics-port 9100 --attestation /etc/aml/attestation.json
#       (flags are the Pod's `args`; CMD is the module alone: with no attestation file it stops)
# Env:  AML_KAFKA_BROKERS, AML_SCHEMA_REGISTRY            (stream/settings.py)
#       MLFLOW_TRACKING_URI                               (services/common/settings.py; the model is
#         loaded as models:/aml-xgb/<version> through this server, there is no file-path option)
#       AML_DB_HOST, AML_DB_PORT, AML_DB_NAME, AML_SERVICE_DB_PASSWORD   (user is always aml_service,
#         for bank_thresholds; the password default is a dev default: a deployment sets it, as a secret)
# Mount: the provenance attestation (results/M05/hi_small/attestation.json on the host, written by
#       `python -m services.common.provenance`; it is NOT in the image) and pass --attestation.
# Metrics: --metrics-port (documented as 9100). OPEN ISSUE: the code binds it to 127.0.0.1 unless
#       AML_METRICS_ADDR is set (see the hand-off report); set AML_METRICS_ADDR=0.0.0.0 in a cluster.
FROM python:3.11.15-slim-bookworm

ARG GIT_SHA=unknown
LABEL org.opencontainers.image.revision=$GIT_SHA \
      org.opencontainers.image.title=scorer

COPY --from=ghcr.io/astral-sh/uv:0.10.8 /uv /usr/local/bin/uv

ENV UV_COMPILE_BYTECODE=1 \
    UV_NO_CACHE=1 \
    UV_LINK_MODE=copy \
    UV_PYTHON_DOWNLOADS=never \
    PYTHONUNBUFFERED=1
WORKDIR /app

# kafka: confluent-kafka + fastavro; ml: xgboost + mlflow (+ lightgbm, scikit-learn, unused by the
# scorer but bundled by the group); svc: psycopg[pool] + prometheus-client (+ fastapi, anthropic,
# rapidfuzz, unused here); connector: pyyaml (services/common/thresholds.py imports it).
COPY pyproject.toml uv.lock ./
RUN uv sync --frozen --no-install-project \
    --only-group kafka --only-group ml --only-group svc --only-group connector

# features/ holds feature_names_v<spec>.txt, which the scorer compares with the model's names.
COPY features/ features/
COPY contracts/score.avsc contracts/feature_vector.avsc contracts/
COPY ml/__init__.py ml/registry.py ml/
COPY stream/__init__.py stream/settings.py stream/
COPY services/__init__.py services/
COPY services/common/ services/common/
COPY services/scorer/ services/scorer/

# Files keep their host mode (spec.yaml is 0600), which the non-root user could not read.
RUN chmod -R a+rX /app/features /app/contracts /app/ml /app/stream /app/services
ENV PATH="/app/.venv/bin:$PATH"
RUN useradd --system --uid 10001 aml
USER aml
CMD ["python", "-m", "services.scorer.main"]
