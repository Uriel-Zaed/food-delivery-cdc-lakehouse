# Spark Structured Streaming for the lakehouse (Phase 3).
#
# One image: Python 3.12 (same as the rest of the repo), a Java 17 runtime, PySpark 4.1.4 from
# PyPI (which bundles the Spark jars), plus the Iceberg, Kafka, Avro and S3A jars listed in
# stream/jars.lock, each verified against a pinned sha256. Runs `local[2]`: one JVM, two cores.

# --- stage 1: download and verify the extra jars (curl stays out of the final image)
FROM python:3.12.12-slim@sha256:f3fa41d74a768c2fce8016b98c191ae8c1bacd8f1152870a3f9f87d350920b7c AS jars
RUN apt-get update && apt-get install -y --no-install-recommends curl ca-certificates && rm -rf /var/lib/apt/lists/*
COPY stream/jars.lock stream/fetch_jars.sh /build/
RUN /build/fetch_jars.sh /jars

# --- stage 2: the runtime
FROM python:3.12.12-slim@sha256:f3fa41d74a768c2fce8016b98c191ae8c1bacd8f1152870a3f9f87d350920b7c

COPY --from=eclipse-temurin:17.0.18_8-jre@sha256:07c1f0f0c3f3c714cea7a9250a8418ec329baa2cea1f77dcda2a7332ff937633 /opt/java/openjdk /opt/java/openjdk
ENV JAVA_HOME=/opt/java/openjdk \
    PATH=/opt/java/openjdk/bin:$PATH \
    PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1 \
    PIP_ROOT_USER_ACTION=ignore \
    # glibc gives every busy thread its own 64 MB malloc arena; a JVM has ~150 threads.
    MALLOC_ARENA_MAX=2 \
    # One driver JVM with two worker threads. Memory is set here because it must be known
    # before the JVM starts (SparkSession.builder is too late for driver memory). Off-heap
    # pools are capped too, so the container's footprint is predictable (see docker-compose).
    PYSPARK_SUBMIT_ARGS="--master local[2] --driver-memory 1536m --driver-java-options '-XX:MaxDirectMemorySize=256m -XX:MaxMetaspaceSize=384m -XX:ReservedCodeCacheSize=128m' pyspark-shell"

# procps: Spark's launch scripts call `ps`.
RUN apt-get update && apt-get install -y --no-install-recommends procps && rm -rf /var/lib/apt/lists/*

# The big, slow-changing layer first: PySpark (about 450 MB of jars).
RUN pip install pyspark==4.1.4
COPY --from=jars /jars/ /tmp/jars/
RUN mv /tmp/jars/*.jar "$(python -c 'import os, pyspark; print(os.path.dirname(pyspark.__file__))')/jars/"

WORKDIR /app
COPY pyproject.toml README.md ./
COPY simulator/src ./simulator/src
COPY cdc/src ./cdc/src
COPY stream/src ./stream/src
RUN pip install .
COPY contracts ./contracts

RUN useradd --create-home --uid 10002 spark
USER spark

EXPOSE 4040
ENTRYPOINT ["lake"]
CMD ["run"]
