# Alert service image (M9 Part B): `tx.scores` -> Postgres alerts/cases/audit_log (services/alerts).
# Build context = repository root. Cloud build (linux/amd64, CLAUDE.md rule 10):
#   docker buildx build --platform linux/amd64 --build-arg GIT_SHA=<sha> \
#     -f infra/docker/alerts/Dockerfile -t alerts:<sha> --load .
#
# Run:  python -m services.alerts.main --metrics-port 9101      (flags are the Pod's `args`)
# Env:  AML_KAFKA_BROKERS, AML_SCHEMA_REGISTRY            (stream/settings.py)
#       AML_DB_HOST, AML_DB_PORT, AML_DB_NAME, AML_SERVICE_DB_PASSWORD   (services/common/settings.py)
# The service connects as `aml_service` (BYPASSRLS, no user input), never `postgres` and never
# `aml_api` (CLAUDE.md rule 11). The password default is a dev default: a deployment sets it, from
# a secret, never baked in. There is no sslmode option: the DSN is built without one, so a TLS-only
# database is not reachable (see the hand-off report). The schema (contracts/postgres_schema.sql)
# and bank_thresholds rows must exist already; the image does not migrate.
# Metrics: --metrics-port (documented as 9101). OPEN ISSUE: bound to 127.0.0.1 unless
#       AML_METRICS_ADDR is set (set AML_METRICS_ADDR=0.0.0.0 in a cluster).
FROM python:3.11.15-slim-bookworm

ARG GIT_SHA=unknown
LABEL org.opencontainers.image.revision=$GIT_SHA \
      org.opencontainers.image.title=alerts

COPY --from=ghcr.io/astral-sh/uv:0.10.8 /uv /usr/local/bin/uv

ENV UV_COMPILE_BYTECODE=1 \
    UV_NO_CACHE=1 \
    UV_LINK_MODE=copy \
    UV_PYTHON_DOWNLOADS=never \
    PYTHONUNBUFFERED=1
WORKDIR /app

# connector: confluent-kafka, fastavro, prometheus-client, pyyaml; svc: psycopg[binary,pool] (+
# fastapi, anthropic, rapidfuzz, unused by the alert service but bundled by the group).
COPY pyproject.toml uv.lock ./
RUN uv sync --frozen --no-install-project --only-group connector --only-group svc

# features/ holds feature_names_v<spec>.txt (services/alerts/main.py:SpecNames).
COPY features/ features/
COPY contracts/score.avsc contracts/
COPY stream/__init__.py stream/settings.py stream/
COPY services/__init__.py services/
COPY services/common/ services/common/
COPY services/alerts/ services/alerts/

# Files keep their host mode (spec.yaml is 0600), which the non-root user could not read.
RUN chmod -R a+rX /app/features /app/contracts /app/stream /app/services
ENV PATH="/app/.venv/bin:$PATH"
RUN useradd --system --uid 10001 aml
USER aml
CMD ["python", "-m", "services.alerts.main"]
