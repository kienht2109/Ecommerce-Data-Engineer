"""Print a bounded sample of raw Debezium records and Kafka metadata."""

from __future__ import annotations

import os

from pyflink.table import EnvironmentSettings, TableEnvironment


KAFKA_BROKER = os.getenv("KAFKA_BROKER", "kafka:19092")
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", "dbserver1.public.streaming_events")
SAMPLE_SIZE = int(os.getenv("SAMPLE_SIZE", "5"))


def main() -> None:
    if SAMPLE_SIZE <= 0:
        raise ValueError("SAMPLE_SIZE must be greater than zero")

    settings = EnvironmentSettings.new_instance().in_batch_mode().build()
    table_env = TableEnvironment.create(settings)
    table_env.get_config().set("parallelism.default", "1")

    table_env.execute_sql(
        f"""
        CREATE TEMPORARY TABLE raw_kafka_streaming_events (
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
            'properties.group.id' = 'flink-raw-kafka-inspector',
            'scan.startup.mode' = 'earliest-offset',
            'scan.bounded.mode' = 'latest-offset',
            'key.format' = 'raw',
            'key.fields' = 'raw_key',
            'value.format' = 'raw',
            'value.fields-include' = 'EXCEPT_KEY'
        )
        """
    )

    print(
        f"Inspecting up to {SAMPLE_SIZE} existing records from "
        f"{KAFKA_TOPIC} via {KAFKA_BROKER}"
    )
    table_env.execute_sql(
        f"""
        SELECT
            raw_key,
            raw_payload,
            source_topic,
            source_partition,
            source_offset,
            kafka_timestamp
        FROM raw_kafka_streaming_events
        LIMIT {SAMPLE_SIZE}
        """
    ).print()


if __name__ == "__main__":
    main()
