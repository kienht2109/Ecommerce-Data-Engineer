"""Continuously clean Bronze Debezium events into a Silver Iceberg table."""

from __future__ import annotations

from pyflink.table import EnvironmentSettings, TableEnvironment

from iceberg_catalog import (
    AWS_ACCESS_KEY_ID,
    AWS_REGION,
    AWS_SECRET_ACCESS_KEY,
    CATALOG_NAME,
    ICEBERG_REST_URI,
    ICEBERG_WAREHOUSE,
    S3_ENDPOINT,
    create_lakehouse_catalog,
)


BRONZE_TABLE = "raw_streaming_events"
SILVER_TABLE = "stg_streaming_events"


def main() -> None:
    settings = EnvironmentSettings.new_instance().in_streaming_mode().build()
    table_env = TableEnvironment.create(settings)
    config = table_env.get_config()
    config.set("parallelism.default", "1")
    config.set("pipeline.name", "silver-streaming-events")

    catalog_name = create_lakehouse_catalog(table_env)
    table_env.execute_sql(f"CREATE DATABASE IF NOT EXISTS {catalog_name}.silver")
    _create_bronze_source(table_env)
    _create_silver_sink(table_env, catalog_name)

    print(
        "Starting continuous Silver streaming job: "
        f"{catalog_name}.bronze.{BRONZE_TABLE} -> "
        f"{catalog_name}.silver.{SILVER_TABLE}"
    )
    table_env.execute_sql(_insert_sql(catalog_name))


def _create_bronze_source(table_env: TableEnvironment) -> None:
    table_env.execute_sql(
        f"""
        CREATE TEMPORARY TABLE bronze_streaming_events_source (
            raw_key STRING,
            raw_payload STRING,
            source_topic STRING,
            source_partition INT,
            source_offset BIGINT,
            kafka_timestamp TIMESTAMP_LTZ(3),
            ingest_ts TIMESTAMP_LTZ(3),
            parsed_event_timestamp AS {_json_after_timestamp("event_timestamp")},
            WATERMARK FOR parsed_event_timestamp AS
                parsed_event_timestamp - INTERVAL '60' MINUTE
        ) WITH (
            'connector' = 'iceberg',
            'catalog-name' = '{CATALOG_NAME}',
            'catalog-type' = 'rest',
            'uri' = '{ICEBERG_REST_URI}',
            'warehouse' = '{ICEBERG_WAREHOUSE}',
            'catalog-database' = 'bronze',
            'catalog-table' = '{BRONZE_TABLE}',
            'io-impl' = 'org.apache.iceberg.aws.s3.S3FileIO',
            's3.endpoint' = '{S3_ENDPOINT}',
            's3.path-style-access' = 'true',
            's3.access-key-id' = '{AWS_ACCESS_KEY_ID}',
            's3.secret-access-key' = '{AWS_SECRET_ACCESS_KEY}',
            'client.region' = '{AWS_REGION}',
            'streaming' = 'true',
            'starting-strategy' = 'TABLE_SCAN_THEN_INCREMENTAL',
            'monitor-interval' = '5s'
        )
        """
    )


def _create_silver_sink(table_env: TableEnvironment, catalog_name: str) -> None:
    table_env.execute_sql(
        f"""
        CREATE TABLE IF NOT EXISTS {catalog_name}.silver.{SILVER_TABLE} (
            event_id STRING NOT NULL,
            event_type STRING,
            event_timestamp TIMESTAMP(3),
            created_ts TIMESTAMP(3),
            customer_id STRING,
            session_id STRING,
            device_type STRING,
            source STRING,
            product_id STRING,
            order_id STRING,
            quantity INT,
            price DECIMAL(12, 2),
            source_topic STRING,
            source_partition INT,
            source_offset BIGINT,
            kafka_timestamp TIMESTAMP_LTZ(3),
            bronze_ingest_ts TIMESTAMP_LTZ(3),
            silver_processed_ts TIMESTAMP_LTZ(3),
            PRIMARY KEY (event_id) NOT ENFORCED
        ) WITH (
            'format-version' = '2',
            'write.upsert.enabled' = 'true'
        )
        """
    )


def _insert_sql(catalog_name: str) -> str:
    return f"""
    INSERT INTO {catalog_name}.silver.{SILVER_TABLE}
    WITH parsed AS (
        SELECT
            {_clean_string(_json_after_string("event_id"), "upper")} AS event_id,
            {_clean_string(_json_after_string("event_type"), "lower")} AS event_type,
            parsed_event_timestamp AS event_timestamp,
            {_json_after_timestamp("created_ts")} AS created_ts,
            {_clean_string(_json_after_string("customer_id"), "upper")} AS customer_id,
            {_clean_string(_json_after_string("session_id"), "upper")} AS session_id,
            {_clean_string(_json_after_string("device_type"), "lower")} AS device_type,
            {_clean_string(_json_after_string("source"), "lower")} AS source,
            {_clean_string(_json_after_string("product_id"), "upper")} AS product_id,
            {_clean_string(_json_after_string("order_id"), "upper")} AS order_id,
            TRY_CAST({_json_after_string("quantity")} AS INT) AS quantity,
            TRY_CAST({_json_after_string("price")} AS DECIMAL(12, 2)) AS price,
            source_topic,
            source_partition,
            source_offset,
            kafka_timestamp,
            ingest_ts AS bronze_ingest_ts,
            COALESCE(
                JSON_VALUE(raw_payload, 'lax $.payload.op'),
                JSON_VALUE(raw_payload, 'lax $.op')
            ) AS debezium_op
        FROM bronze_streaming_events_source
    ),
    ranked AS (
        SELECT
            *,
            ROW_NUMBER() OVER (
                PARTITION BY event_id
                ORDER BY created_ts DESC, source_offset DESC
            ) AS row_num
        FROM parsed
        WHERE event_id IS NOT NULL
            AND event_timestamp IS NOT NULL
            AND COALESCE(debezium_op, '') <> 'd'
    )
    SELECT
        event_id,
        event_type,
        event_timestamp,
        created_ts,
        customer_id,
        session_id,
        device_type,
        source,
        product_id,
        order_id,
        quantity,
        price,
        source_topic,
        source_partition,
        source_offset,
        kafka_timestamp,
        bronze_ingest_ts,
        CURRENT_TIMESTAMP AS silver_processed_ts
    FROM ranked
    WHERE row_num = 1
    """


def _json_after_string(field_name: str) -> str:
    return (
        f"COALESCE("
        f"JSON_VALUE(raw_payload, 'lax $.payload.after.{field_name}'), "
        f"JSON_VALUE(raw_payload, 'lax $.after.{field_name}')"
        f")"
    )


def _json_after_timestamp(field_name: str) -> str:
    raw_value = _json_after_string(field_name)
    return (
        "COALESCE("
        f"CAST(TO_TIMESTAMP_LTZ("
        f"TRY_CAST(TRY_CAST({raw_value} AS BIGINT) / 1000 AS BIGINT), 3"
        f") AS TIMESTAMP(3)), "
        f"TRY_CAST(REPLACE({raw_value}, 'T', ' ') AS TIMESTAMP(3))"
        ")"
    )


def _clean_string(expression: str, case: str | None = None) -> str:
    cleaned = f"NULLIF(TRIM(CAST({expression} AS STRING)), '')"
    if case == "upper":
        return f"UPPER({cleaned})"
    if case == "lower":
        return f"LOWER({cleaned})"
    return cleaned


if __name__ == "__main__":
    main()
