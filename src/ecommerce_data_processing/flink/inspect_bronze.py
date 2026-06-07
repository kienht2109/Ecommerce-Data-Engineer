"""Print the current row count and a small sample from the Bronze Iceberg table."""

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

    print("Current Bronze row count:")
    table_env.execute_sql(
        f"SELECT COUNT(*) AS row_count FROM {catalog_name}.bronze.raw_streaming_events"
    ).print()

    print(f"Latest {SAMPLE_SIZE} Bronze records by Kafka offset:")
    table_env.execute_sql(
        f"""
        SELECT
            source_topic,
            source_partition,
            source_offset,
            kafka_timestamp,
            ingest_ts
        FROM {catalog_name}.bronze.raw_streaming_events
        ORDER BY source_offset DESC
        LIMIT {SAMPLE_SIZE}
        """
    ).print()


if __name__ == "__main__":
    main()
