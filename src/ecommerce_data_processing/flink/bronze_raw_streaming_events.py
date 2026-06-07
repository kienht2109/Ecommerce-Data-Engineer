"""Continuously append raw Debezium Kafka records to an Iceberg Bronze table."""

from __future__ import annotations

import os

from pyflink.table import EnvironmentSettings, TableEnvironment

from iceberg_catalog import create_lakehouse_catalog


KAFKA_BROKER = os.getenv("KAFKA_BROKER", "kafka:19092")
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", "dbserver1.public.streaming_events")


def main() -> None:
    settings = EnvironmentSettings.new_instance().in_streaming_mode().build()
    table_env = TableEnvironment.create(settings)
    config = table_env.get_config()
    config.set("parallelism.default", "1")
    config.set("pipeline.name", "bronze-raw-streaming-events")

    catalog_name = create_lakehouse_catalog(table_env)
    table_env.execute_sql(f"CREATE DATABASE IF NOT EXISTS {catalog_name}.bronze")
    table_env.execute_sql(
        f"""
        CREATE TABLE IF NOT EXISTS {catalog_name}.bronze.raw_streaming_events (
            raw_key STRING,
            raw_payload STRING,
            source_topic STRING,
            source_partition INT,
            source_offset BIGINT,
            kafka_timestamp TIMESTAMP_LTZ(3),
            ingest_ts TIMESTAMP_LTZ(3)
        )
        """
    )

    table_env.execute_sql(
        f"""
        CREATE TEMPORARY TABLE kafka_streaming_events (
            raw_key STRING,
            raw_payload STRING,
            source_topic STRING METADATA FROM 'topic' VIRTUAL,
            source_partition INT METADATA FROM 'partition' VIRTUAL,
            source_offset BIGINT METADATA FROM 'offset' VIRTUAL,
            kafka_timestamp TIMESTAMP_LTZ(3) METADATA FROM 'timestamp' VIRTUAL
        ) WITH (
            'connector' = 'kafka',
            'topic' = '{KAFKA_TOPIC}',
            'properties.bootstrap.servers' = '{KAFKA_BROKER}',
            'properties.group.id' = 'flink-bronze-raw-streaming-events',
            'scan.startup.mode' = 'earliest-offset',
            'key.format' = 'raw',
            'key.fields' = 'raw_key',
            'value.format' = 'raw',
            'value.fields-include' = 'EXCEPT_KEY'
        )
        """
    )

    print(
        "Starting continuous Bronze ingestion: "
        f"{KAFKA_TOPIC} -> {catalog_name}.bronze.raw_streaming_events"
    )
    table_env.execute_sql(
        f"""
        INSERT INTO {catalog_name}.bronze.raw_streaming_events
        SELECT
            raw_key,
            raw_payload,
            source_topic,
            source_partition,
            source_offset,
            kafka_timestamp,
            CURRENT_TIMESTAMP
        FROM kafka_streaming_events
        """
    )


if __name__ == "__main__":
    main()
