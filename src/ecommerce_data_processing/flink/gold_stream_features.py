"""Continuously build Gold streaming customer features from Silver events."""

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


SILVER_TABLE = "stg_streaming_events"
FEATURE_TABLE = "feat_stream_60m"


def main() -> None:
    settings = EnvironmentSettings.new_instance().in_streaming_mode().build()
    table_env = TableEnvironment.create(settings)
    config = table_env.get_config()
    config.set("parallelism.default", "1")
    config.set("pipeline.name", "gold-stream-features")

    catalog_name = create_lakehouse_catalog(table_env)
    table_env.execute_sql(f"CREATE DATABASE IF NOT EXISTS {catalog_name}.gold_ecommerce")
    _create_silver_source(table_env)
    _create_feature_sink(table_env, catalog_name)

    print(
        "Starting continuous Gold stream feature job: "
        f"{catalog_name}.silver.{SILVER_TABLE} -> "
        f"{catalog_name}.gold_ecommerce.{FEATURE_TABLE}"
    )
    table_env.execute_sql(_insert_sql(catalog_name))


def _create_silver_source(table_env: TableEnvironment) -> None:
    table_env.execute_sql(
        f"""
        CREATE TEMPORARY TABLE silver_streaming_events_source (
            event_id STRING,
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
            WATERMARK FOR event_timestamp AS event_timestamp - INTERVAL '60' MINUTE
        ) WITH (
            'connector' = 'iceberg',
            'catalog-name' = '{CATALOG_NAME}',
            'catalog-type' = 'rest',
            'uri' = '{ICEBERG_REST_URI}',
            'warehouse' = '{ICEBERG_WAREHOUSE}',
            'catalog-database' = 'silver',
            'catalog-table' = '{SILVER_TABLE}',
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


def _create_feature_sink(table_env: TableEnvironment, catalog_name: str) -> None:
    table_env.execute_sql(
        f"""
        CREATE TABLE IF NOT EXISTS {catalog_name}.gold_ecommerce.{FEATURE_TABLE} (
            customer_id STRING NOT NULL,
            event_timestamp TIMESTAMP(3) NOT NULL,
            created_ts TIMESTAMP(3),
            f_stream_views_30m BIGINT,
            f_stream_add_to_cart_30m BIGINT,
            f_stream_cart_to_purchase_ratio_60m DECIMAL(18, 4),
            gold_processed_ts TIMESTAMP_LTZ(3),
            PRIMARY KEY (customer_id, event_timestamp) NOT ENFORCED
        ) WITH (
            'format-version' = '2',
            'write.upsert.enabled' = 'true'
        )
        """
    )


def _insert_sql(catalog_name: str) -> str:
    return f"""
    INSERT INTO {catalog_name}.gold_ecommerce.{FEATURE_TABLE}
    WITH current_events AS (
        SELECT
            customer_id,
            event_timestamp,
            MAX(created_ts) AS created_ts
        FROM silver_streaming_events_source
        WHERE customer_id IS NOT NULL
            AND event_timestamp IS NOT NULL
        GROUP BY customer_id, event_timestamp
    ),
    history_events AS (
        SELECT
            customer_id,
            event_timestamp,
            event_type
        FROM silver_streaming_events_source
        WHERE customer_id IS NOT NULL
            AND event_timestamp IS NOT NULL
    )
    SELECT
        c.customer_id,
        c.event_timestamp,
        c.created_ts,
        CAST(
            SUM(
                CASE
                    WHEN h.event_type = 'view'
                        AND h.event_timestamp >= c.event_timestamp - INTERVAL '30' MINUTE
                    THEN 1 ELSE 0
                END
            ) AS BIGINT
        ) AS f_stream_views_30m,
        CAST(
            SUM(
                CASE
                    WHEN h.event_type = 'add_to_cart'
                        AND h.event_timestamp >= c.event_timestamp - INTERVAL '30' MINUTE
                    THEN 1 ELSE 0
                END
            ) AS BIGINT
        ) AS f_stream_add_to_cart_30m,
        CASE
            WHEN SUM(CASE WHEN h.event_type = 'add_to_cart' THEN 1 ELSE 0 END) > 0 THEN
                CAST(
                    CAST(SUM(CASE WHEN h.event_type = 'purchase' THEN 1 ELSE 0 END) AS DECIMAL(18, 4))
                    / CAST(SUM(CASE WHEN h.event_type = 'add_to_cart' THEN 1 ELSE 0 END) AS DECIMAL(18, 4))
                    AS DECIMAL(18, 4)
                )
            ELSE CAST(0 AS DECIMAL(18, 4))
        END AS f_stream_cart_to_purchase_ratio_60m,
        CURRENT_TIMESTAMP AS gold_processed_ts
    FROM current_events AS c
    LEFT JOIN history_events AS h
        ON c.customer_id = h.customer_id
        AND h.event_timestamp BETWEEN c.event_timestamp - INTERVAL '60' MINUTE
            AND c.event_timestamp
    GROUP BY c.customer_id, c.event_timestamp, c.created_ts
    """


if __name__ == "__main__":
    main()
