FROM python:3.11-slim

ENV PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1 \
    DAGSTER_HOME=/opt/dagster/home \
    OLIST_PROJECT_ROOT=/app \
    PYTHONPATH=/app/orchestration

WORKDIR /app
COPY orchestration/requirements.txt orchestration/requirements.txt
RUN pip install -r orchestration/requirements.txt

COPY contracts contracts
COPY infra/debezium infra/debezium
COPY dbt dbt
COPY orchestration orchestration

# Build the dbt manifest at image build time (no warehouse connection needed for parse).
RUN cd dbt && dbt parse --profiles-dir . --target-path target \
    && mkdir -p "$DAGSTER_HOME" /data /reports \
    && touch "$DAGSTER_HOME/dagster.yaml"

EXPOSE 3000
CMD ["dagster", "dev", "-h", "0.0.0.0", "-p", "3000", "-m", "olist_cdc.definitions"]
