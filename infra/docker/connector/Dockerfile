# Image for the M3 connectors (one container per bank). Moved here from infra/compose/apps/ in M9
# so every image lives under infra/docker/<name>/ (listed in infra/docker/images.yaml). The build
# context is the repository root; infra/compose/docker-compose.yml builds it for the local stack.
#
# Built for this machine's architecture locally. Cloud images are linux/amd64 (CLAUDE.md rule 10):
#   docker buildx build --platform linux/amd64 --build-arg GIT_SHA=<sha> \
#     -f infra/docker/connector/Dockerfile -t connector:<sha> --load .
# both base tags below publish amd64 and arm64. Python 3.11.15 is the version in uv.lock's venv.
# Dependencies come from the `connector` group of pyproject.toml, pinned by uv.lock.
#
# Run:  python -m stream.connectors.run --bank A|B --metrics-port 8000   (CMD is bank A; compose and
#       Kubernetes pass the full command, so B is a different `command`/`args`, not another image)
# Env:  AML_KAFKA_BROKERS, AML_SCHEMA_REGISTRY (stream/settings.py). Metrics: 8000 (all interfaces).
FROM python:3.11.15-slim-bookworm

ARG GIT_SHA=unknown
LABEL org.opencontainers.image.revision=$GIT_SHA \
      org.opencontainers.image.title=connector

COPY --from=ghcr.io/astral-sh/uv:0.10.8 /uv /usr/local/bin/uv

ENV UV_COMPILE_BYTECODE=1 \
    UV_NO_CACHE=1 \
    UV_LINK_MODE=copy \
    UV_PYTHON_DOWNLOADS=never \
    PYTHONUNBUFFERED=1
WORKDIR /app

COPY pyproject.toml uv.lock ./
RUN uv sync --frozen --no-install-project --only-group connector

# Only what a connector imports: the money code and its tables, the bank YAMLs, the Avro contract.
COPY features/ features/
COPY connectors/ connectors/
COPY contracts/canonical_tx.avsc contracts/canonical_tx.avsc
COPY stream/__init__.py stream/settings.py stream/
COPY stream/connectors/ stream/connectors/

# Files keep their host mode (spec.yaml is 0600), which the non-root user below could not read.
RUN chmod -R a+rX /app/features /app/connectors /app/contracts /app/stream
ENV PATH="/app/.venv/bin:$PATH"
RUN useradd --system --uid 10001 aml
USER aml
CMD ["python", "-m", "stream.connectors.run", "--bank", "A", "--metrics-port", "8000"]
