# Iceberg REST catalog, with its state (namespaces, table -> metadata.json pointers) in Postgres.
#
# apache/iceberg-rest-fixture is the reference REST server from the Iceberg project. It wraps a
# JdbcCatalog and ships only the SQLite driver, so we add the PostgreSQL JDBC driver, pinned and
# checksummed like every other download in this repo. See docs/adr/0010.
FROM apache/iceberg-rest-fixture:1.10.1@sha256:f7d679d30ac9c640bdeb2c015dff533cd3c8f1c7d491ebcb5d436f9a42db1d6f

ARG PGJDBC_VERSION=42.7.15
ARG PGJDBC_SHA256=9776fca62dfc84f312d5c1aff9791f6f3cf56d518a8eca4a3a8dca7a95ef8881

USER root
RUN set -eu; \
    jar=/usr/lib/iceberg-rest/postgresql.jar; \
    curl -fsSL -o "$jar" "https://repo1.maven.org/maven2/org/postgresql/postgresql/${PGJDBC_VERSION}/postgresql-${PGJDBC_VERSION}.jar"; \
    echo "${PGJDBC_SHA256}  $jar" | sha256sum -c -; \
    chown iceberg:iceberg "$jar"
USER iceberg:iceberg

# Same server, with the driver on the classpath (java -jar would ignore -cp).
CMD ["java", "-cp", "iceberg-rest-adapter.jar:postgresql.jar", "org.apache.iceberg.rest.RESTCatalogServer"]
