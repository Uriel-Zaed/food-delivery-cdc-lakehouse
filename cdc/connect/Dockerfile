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
