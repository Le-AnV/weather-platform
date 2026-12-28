FROM apache/airflow:3.0.6-python3.12

COPY --from=ghcr.io/astral-sh/uv:latest /uv /bin/uv

USER airflow

# Install core runtime dependencies and astronomer-cosmos (>=1.11 for Airflow 3)
# into Airflow's active virtualenv (/home/airflow/.local).
RUN uv pip install --no-cache \
    "pydantic>=2.7" \
    "pydantic-settings>=2.3" \
    "pyyaml>=6.0" \
    "boto3>=1.34" \
    "psycopg2-binary>=2.9" \
    "python-dotenv>=1.0" \
    "polars>=1.0" \
    "httpx>=0.27" \
    "tenacity>=8.3" \
    "pandera[polars]>=0.20" \
    "duckdb>=1.1" \
    "astronomer-cosmos>=1.11"

# Install dbt-core and dbt-postgres in a dedicated virtualenv so dbt dependencies
# never conflict with Apache Airflow 3.0.6 or its SQLAlchemy/provider pins.
RUN uv venv /opt/airflow/dbt_venv && \
    uv pip install --python /opt/airflow/dbt_venv/bin/python --no-cache \
        "dbt-core>=1.9,<2.0" \
        "dbt-postgres>=1.9,<2.0"

ENV DBT_EXECUTABLE_PATH=/opt/airflow/dbt_venv/bin/dbt

COPY --chown=airflow:root pyproject.toml /opt/airflow/pyproject.toml
COPY --chown=airflow:root src /opt/airflow/src

# Install weather_platform without overriding Airflow's pinned constraints
RUN uv pip install --no-cache --no-deps /opt/airflow
