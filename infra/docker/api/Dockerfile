# Review API image (M14): services/api (FastAPI), the maker-checker queue and case endpoints.
# Build context = repository root. Cloud build (linux/amd64, CLAUDE.md rule 10):
#   docker buildx build --platform linux/amd64 --build-arg GIT_SHA=<sha> \
#     -f infra/docker/api/Dockerfile -t api:<sha> --load .
#
# Run:  python -m services.api.main --host 0.0.0.0 --port 8000       (the Pod's `args`)
# Env:  AML_DB_HOST, AML_DB_PORT, AML_DB_NAME, AML_API_DB_PASSWORD, AML_API_DEFAULT_BANK
# It connects as `aml_api` ONLY, through services/common/db.py:tenant_tx (CLAUDE.md rule 11): Postgres
# row-level security decides which rows a request sees. It is never given the `aml_service` password
# (the chart passes only the `aml_api` key of the postgres-credentials Secret).
# Metrics: GET /metrics on the same port; liveness GET /healthz.
FROM python:3.11.15-slim-bookworm

ARG GIT_SHA=unknown
LABEL org.opencontainers.image.revision=$GIT_SHA \
      org.opencontainers.image.title=api

COPY --from=ghcr.io/astral-sh/uv:0.10.8 /uv /usr/local/bin/uv

ENV UV_COMPILE_BYTECODE=1 \
    UV_NO_CACHE=1 \
    UV_LINK_MODE=copy \
    UV_PYTHON_DOWNLOADS=never \
    PYTHONUNBUFFERED=1
WORKDIR /app

COPY pyproject.toml uv.lock ./
RUN uv sync --frozen --no-install-project --only-group svc

COPY services/__init__.py services/
COPY services/common/ services/common/
COPY services/api/ services/api/

RUN chmod -R a+rX /app/services
ENV PATH="/app/.venv/bin:$PATH"
RUN useradd --system --uid 10001 aml
USER aml
CMD ["python", "-m", "services.api.main", "--host", "0.0.0.0"]
