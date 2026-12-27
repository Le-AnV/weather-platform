FROM apache/airflow:2.10.5-python3.12

COPY --from=ghcr.io/astral-sh/uv:latest /uv /bin/uv

USER airflow

# Install core runtime dependencies into Airflow's active virtualenv (/home/airflow/.local).
# SQLAlchemy (<2.0) is intentionally left at Apache Airflow 2.10.5's pre-installed version
# to stay compatible with Airflow's ORM constraints.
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
    "duckdb>=1.1"

COPY --chown=airflow:root pyproject.toml /opt/airflow/pyproject.toml
COPY --chown=airflow:root src /opt/airflow/src

# Install weather_platform without overriding Airflow's pinned constraints
RUN uv pip install --no-cache --no-deps /opt/airflow
