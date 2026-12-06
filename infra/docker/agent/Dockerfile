# Case-draft worker image (M14): the outbox worker of services/agent (case_jobs -> Claude -> case_drafts).
# Build context = repository root. Cloud build (linux/amd64, CLAUDE.md rule 10):
#   docker buildx build --platform linux/amd64 --build-arg GIT_SHA=<sha> \
#     -f infra/docker/agent/Dockerfile -t agent:<sha> --load .
#
# Run:  python -m services.agent.worker --enable --spend --follow --workers 1 --max-usd 0.50 \
#         --count-stored-spend --ds hi_small --metrics-port 9102     (the Pod's `args`, infra/helm/apps)
# Env:  AML_ANTHROPIC_API_KEY  from the Secret `anthropic-api-key` (`make cloud-llm-secret`): never baked in
#       AML_DB_HOST, AML_DB_PORT, AML_DB_NAME, AML_SERVICE_DB_PASSWORD   (services/common/settings.py)
#       AML_CATALOG=glue, AWS_REGION: the evidence reads raw_transactions from the Glue catalog
#       (services/agent/evidence.py:open_lake_table); credentials by EKS Pod Identity (SA `agent`)
# It connects as `aml_service` (never `postgres`, never `aml_api`). The prompt is frozen (D65): the
# files are copied as they are. The model names and prices are config/agent.yaml and config/prices.yaml.
FROM python:3.11.15-slim-bookworm

ARG GIT_SHA=unknown
LABEL org.opencontainers.image.revision=$GIT_SHA \
      org.opencontainers.image.title=agent

COPY --from=ghcr.io/astral-sh/uv:0.10.8 /uv /usr/local/bin/uv

ENV UV_COMPILE_BYTECODE=1 \
    UV_NO_CACHE=1 \
    UV_LINK_MODE=copy \
    UV_PYTHON_DOWNLOADS=never \
    PYTHONUNBUFFERED=1
WORKDIR /app

# svc: psycopg[pool], prometheus-client, anthropic, rapidfuzz (+ fastapi, uvicorn unused here);
# connector: pyyaml; lake: pyiceberg[glue,s3fs,pyarrow] + duckdb (+ sql-postgres, unused on EKS);
# agent: jinja2 (the prompt template).
COPY pyproject.toml uv.lock ./
RUN uv sync --frozen --no-install-project \
    --only-group svc --only-group connector --only-group lake --only-group agent

COPY config/agent.yaml config/prices.yaml config/
COPY contracts/agent_output.schema.json contracts/
COPY stream/__init__.py stream/settings.py stream/
COPY services/__init__.py services/
COPY services/common/ services/common/
COPY services/agent/ services/agent/

RUN chmod -R a+rX /app/config /app/contracts /app/stream /app/services
ENV PATH="/app/.venv/bin:$PATH"
RUN useradd --system --uid 10001 aml
USER aml
CMD ["python", "-m", "services.agent.worker"]
