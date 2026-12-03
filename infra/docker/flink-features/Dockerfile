# Flink feature job image (M9 Part B): the official Flink 1.20.5 / Java 17 image (the same tag as
# the local compose Flink) + the job's fat jar + the S3 filesystem plugin, for the Flink Kubernetes
# Operator in application mode:
#   spec.image: <ecr>/flink-features:<sha>
#   spec.job.jarURI: local:///opt/flink/usrlib/flink-features.jar
#   spec.job.entryClass: com.streamaml.features.FeatureJob
#   spec.job.args: [--bootstrap, ..., --registry, ..., --run-id, ..., --checkpoint-dir, s3://.../checkpoints/<run>,
#                   --mode, eos, --parallelism, 8]       (arguments: JobConfig.java; env vars are not read)
# Build context = repository root. The jar is BUILT HERE from the committed sources (stage 1), not
# copied from a host target/ directory, so the image is the SHA it is labelled with. Cloud build:
#   docker buildx build --platform linux/amd64 --build-arg GIT_SHA=<sha> \
#     -f infra/docker/flink-features/Dockerfile -t flink-features:<sha> --load .
# Tests are skipped in the image build (`make flink-test` runs them); the jar equals `make flink-build`
# without them.
#
# S3 plugin (rule 8; Flink 1.20 docs, "Amazon S3" filesystems page): the jars sit in /opt/flink/opt
# and the docs say to copy ONE of them into plugins/<own-dir>/ before start-up. The same page
# recommends flink-s3-fs-presto for checkpointing and says IAM roles are the recommended credentials;
# it does not mention EKS Pod Identity, and the page does not say whether the AWS SDK inside the jar
# reads Pod Identity's AWS_CONTAINER_CREDENTIALS_FULL_URI + token file (the jar does contain
# com.amazonaws.auth.ContainerCredentialsProvider$FullUriCredentialsEndpointProvider; NOT verified
# against a real token). Load only one of the two: both register s3://. Switch with
# --build-arg S3_PLUGIN=flink-s3-fs-hadoop (that jar also registers s3a://).
# Flink web UI 8081, RPC 6123, blob 6124; metrics: none configured here (flink-metrics-prometheus
# is in /opt/flink/plugins and is enabled by the FlinkDeployment's flinkConfiguration, port 9249).
ARG FLINK_IMAGE=flink:1.20.5-java17
ARG MAVEN_IMAGE=maven:3.9.11-eclipse-temurin-17

FROM ${MAVEN_IMAGE} AS build
WORKDIR /build
# Layout the pom expects: ../../contracts (Avro sources) and ../../features (feature_names_v1.txt).
COPY contracts/canonical_tx.avsc contracts/feature_vector.avsc contracts/
COPY features/feature_names_v1.txt features/
COPY stream/flink-features/pom.xml stream/flink-features/pom.xml
COPY stream/flink-features/src stream/flink-features/src
RUN --mount=type=cache,target=/root/.m2 \
    mvn -B -q -f stream/flink-features/pom.xml -Dmaven.test.skip=true package \
    && cp stream/flink-features/target/flink-features-0.1.0.jar /flink-features.jar

FROM ${FLINK_IMAGE}
ARG GIT_SHA=unknown
ARG S3_PLUGIN=flink-s3-fs-presto
LABEL org.opencontainers.image.revision=$GIT_SHA \
      org.opencontainers.image.title=flink-features
ARG FLINK_VERSION=1.20.5
RUN mkdir -p /opt/flink/plugins/${S3_PLUGIN} \
    && cp /opt/flink/opt/${S3_PLUGIN}-${FLINK_VERSION}.jar /opt/flink/plugins/${S3_PLUGIN}/ \
    && mkdir -p /opt/flink/usrlib
COPY --from=build --chown=flink:flink /flink-features.jar /opt/flink/usrlib/flink-features.jar
# The base image's entrypoint (docker-entrypoint.sh) runs as user flink (uid 9999); the operator
# supplies the command (jobmanager / taskmanager / standalone-job).
