# Kafka Connect + Debezium, plus Confluent's Avro converter.
#
# The Debezium image ships the connectors but not the Avro converter (it is licensed separately,
# under the Confluent Community License). We add it as a Connect plugin, pinned and checksummed:
# a supply-chain habit, so a tampered or changed download fails the build.
FROM quay.io/debezium/connect:3.7.1.Final

ARG AVRO_CONVERTER_VERSION=8.4.1
# MD5 published by the Confluent Hub API for this exact archive.
ARG AVRO_CONVERTER_MD5=89577029d415572dc104b310e51c40a7

RUN set -eu; \
    zip="confluentinc-kafka-connect-avro-converter-${AVRO_CONVERTER_VERSION}.zip"; \
    curl -fsSL -o "/tmp/$zip" \
      "https://hub-downloads.confluent.io/api/plugins/confluentinc/kafka-connect-avro-converter/versions/${AVRO_CONVERTER_VERSION}/$zip"; \
    echo "${AVRO_CONVERTER_MD5}  /tmp/$zip" | md5sum -c -; \
    unzip -q "/tmp/$zip" -d /tmp/avro; \
    mkdir -p /kafka/connect/avro-converter; \
    cp /tmp/avro/*/lib/*.jar /kafka/connect/avro-converter/; \
    rm -rf "/tmp/$zip" /tmp/avro

# Prometheus JMX exporter (Phase 5a observability). Kafka Connect and Debezium publish their
# metrics as JMX MBeans; this Java agent runs inside the Connect JVM and serves them over HTTP,
# in Prometheus text format, on :9404/metrics. Pinned and checksum-verified like the Avro
# converter (SHA-256 published with the GitHub release). See ADR 0016.
#
# It lives in its own folder, not in /kafka/libs (the Connect classpath, where its shaded
# dependencies could clash with Connect's) and not in /kafka/config (a VOLUME: Compose keeps
# the old copy when the container is recreated, so an edited metrics.yaml would be ignored).
ARG JMX_EXPORTER_VERSION=1.7.0
ARG JMX_EXPORTER_SHA256=0ad843261c567d1924a017d542e14c40f2afff523d940c25ee000742fde4b3a9

RUN set -eu; \
    jar="jmx_prometheus_javaagent-${JMX_EXPORTER_VERSION}.jar"; \
    curl -fsSL -o "/tmp/$jar" \
      "https://github.com/prometheus/jmx_exporter/releases/download/${JMX_EXPORTER_VERSION}/$jar"; \
    echo "${JMX_EXPORTER_SHA256}  /tmp/$jar" | sha256sum -c -; \
    mkdir -p /kafka/jmx-exporter; \
    mv "/tmp/$jar" /kafka/jmx-exporter/jmx_prometheus_javaagent.jar

# Which MBeans become which metrics (rules and why: see the file).
COPY metrics.yaml /kafka/jmx-exporter/metrics.yaml
# kafka-run-class.sh passes KAFKA_OPTS to the JVM; the entrypoint appends its own options to it.
ENV KAFKA_OPTS="-javaagent:/kafka/jmx-exporter/jmx_prometheus_javaagent.jar=9404:/kafka/jmx-exporter/metrics.yaml"
