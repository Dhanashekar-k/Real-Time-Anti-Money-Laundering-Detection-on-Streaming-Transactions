# MLflow server image (M9 Part B): the model registry the scorer reads (`MLFLOW_TRACKING_URI`).
# Build context = repository root (nothing is copied from it). Cloud build (linux/amd64, rule 10):
#   docker buildx build --platform linux/amd64 --build-arg GIT_SHA=<sha> \
#     -f infra/docker/mlflow/Dockerfile -t mlflow:<sha> --load .
#
# The official image has no Postgres driver (the compose image adds psycopg2, infra/compose/mlflow)
# and no S3 client: the backend store is Postgres and the artifact root is s3://<scale bucket>/models
# behind `--serve-artifacts`, so the clients (scorer, publish tool) need neither boto3 nor S3 rights.
# Keep the MLflow tag in step with the `mlflow` pin in pyproject.toml / uv.lock and with the compose
# image: `cloud-model-publish` copies registry rows between two servers and refuses a different
# database revision.
FROM ghcr.io/mlflow/mlflow:v3.18.0

ARG GIT_SHA=unknown
LABEL org.opencontainers.image.revision=$GIT_SHA \
      org.opencontainers.image.title=mlflow

RUN pip install --no-cache-dir psycopg2-binary==2.9.13 boto3==1.43.117
