"""Print row counts and a small sample from the streaming Silver table."""

from __future__ import annotations

import os

from pyflink.table import EnvironmentSettings, TableEnvironment

from iceberg_catalog import create_lakehouse_catalog


SAMPLE_SIZE = int(os.getenv("SAMPLE_SIZE", "5"))


def main() -> None:
    if SAMPLE_SIZE <= 0:
        raise ValueError("SAMPLE_SIZE must be greater than zero")

    settings = EnvironmentSettings.new_instance().in_batch_mode().build()
    table_env = TableEnvironment.create(settings)
    table_env.get_config().set("parallelism.default", "1")

    catalog_name = create_lakehouse_catalog(table_env)
    table_name = f"{catalog_name}.silver.stg_streaming_events"

    print("Current streaming Silver row count:")
    table_env.execute_sql(f"SELECT COUNT(*) AS row_count FROM {table_name}").print()

    print("Duplicate event_id rows in streaming Silver:")
    table_env.execute_sql(
        f"""
        SELECT COALESCE(SUM(duplicate_rows), 0) AS duplicate_event_id_rows
        FROM (
            SELECT COUNT(*) - 1 AS duplicate_rows
            FROM {table_name}
            GROUP BY event_id
            HAVING COUNT(*) > 1
        )
        """
    ).print()

    print(f"Latest {SAMPLE_SIZE} streaming Silver records by Kafka offset:")
    table_env.execute_sql(
        f"""
        SELECT
            event_id,
            event_type,
            event_timestamp,
            created_ts,
            customer_id,
            product_id,
            order_id,
            source_offset,
            bronze_ingest_ts,
            silver_processed_ts
        FROM {table_name}
        ORDER BY source_offset DESC
        LIMIT {SAMPLE_SIZE}
        """
    ).print()


if __name__ == "__main__":
    main()
