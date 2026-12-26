"""Platform smoke-test DAG.

Verifies that:
1. The locations catalog loads cleanly (25 locations: 20 Vietnam + 5 ASEAN).
2. PostgreSQL is reachable and all required warehouse schemas exist.
3. MinIO / S3 object storage is reachable and default Medallion buckets exist.
"""

from __future__ import annotations

from datetime import UTC, datetime
from typing import Any

from airflow.decorators import dag, task

EXPECTED_TOTAL_LOCATIONS = 25
EXPECTED_VN_LOCATIONS = 20
EXPECTED_ASEAN_LOCATIONS = 5
EXPECTED_SCHEMAS = ("raw", "staging", "intermediate", "marts", "meta")


@dag(
    dag_id="platform_healthcheck",
    description="Smoke test verifying locations catalog, PostgreSQL schemas, and MinIO buckets.",
    schedule=None,
    start_date=datetime(2026, 1, 1, tzinfo=UTC),
    catchup=False,
    tags=["platform", "healthcheck"],
)
def platform_healthcheck() -> None:
    @task
    def check_locations_config() -> dict[str, int]:
        from weather_platform.locations import load_locations

        locations = load_locations()
        total_count = len(locations)
        vn_count = sum(1 for loc in locations if loc.country_code == "VN")
        asean_count = total_count - vn_count

        if total_count != EXPECTED_TOTAL_LOCATIONS:
            raise AssertionError(
                f"Expected {EXPECTED_TOTAL_LOCATIONS} total locations, got {total_count}"
            )
        if vn_count != EXPECTED_VN_LOCATIONS:
            raise AssertionError(
                f"Expected {EXPECTED_VN_LOCATIONS} Vietnamese locations, got {vn_count}"
            )
        if asean_count != EXPECTED_ASEAN_LOCATIONS:
            raise AssertionError(
                f"Expected {EXPECTED_ASEAN_LOCATIONS} ASEAN capital locations, got {asean_count}"
            )

        return {
            "total": total_count,
            "vietnam": vn_count,
            "asean": asean_count,
        }

    @task
    def check_postgres() -> dict[str, Any]:
        from sqlalchemy import text

        from weather_platform.db import check_db_connection, create_db_engine

        if not check_db_connection():
            raise RuntimeError("PostgreSQL healthcheck failed: unable to connect.")

        engine = create_db_engine()
        try:
            with engine.connect() as conn:
                rows = conn.execute(
                    text(
                        "SELECT schema_name FROM information_schema.schemata "
                        "WHERE schema_name = ANY(:schemas)"
                    ),
                    {"schemas": list(EXPECTED_SCHEMAS)},
                ).fetchall()
        finally:
            engine.dispose()

        found_schemas = sorted(row[0] for row in rows)
        missing_schemas = sorted(set(EXPECTED_SCHEMAS) - set(found_schemas))
        if missing_schemas:
            raise AssertionError(f"Missing required PostgreSQL schemas: {missing_schemas}")

        return {"connected": True, "schemas": found_schemas}

    @task
    def check_minio() -> dict[str, Any]:
        from weather_platform.storage import ObjectStorageClient

        client = ObjectStorageClient()
        expected_buckets = client.ensure_default_buckets()

        response = client.client.list_buckets()
        existing_buckets = {bucket["Name"] for bucket in response.get("Buckets", [])}
        missing_buckets = sorted(set(expected_buckets) - existing_buckets)
        if missing_buckets:
            raise AssertionError(f"Missing required MinIO/S3 buckets: {missing_buckets}")

        return {"buckets": sorted(expected_buckets)}

    check_locations_config() >> check_postgres() >> check_minio()


platform_healthcheck()
