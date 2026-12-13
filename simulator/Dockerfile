# Small image for the app simulator and the CDC and lake tools (`simulator ...`, `cdc ...`,
# `lake verify`; the Spark commands of `lake` need the Spark image instead).
FROM python:3.12.12-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1 \
    PIP_ROOT_USER_ACTION=ignore \
    MIGRATIONS_DIR=/app/app_db/migrations

WORKDIR /app

# Dependencies first, so code changes don't reinstall them (Docker layer caching).
COPY pyproject.toml README.md ./
COPY simulator/src ./simulator/src
COPY cdc/src ./cdc/src
COPY stream/src ./stream/src
RUN pip install .

COPY app_db/migrations ./app_db/migrations
COPY contracts ./contracts
COPY cdc/connectors ./cdc/connectors

# Never run as root inside the container.
RUN useradd --create-home --uid 10001 app
USER app

ENTRYPOINT ["simulator"]
CMD ["run"]
