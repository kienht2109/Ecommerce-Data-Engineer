"""Build Gold-layer batch pipeline foundations from Silver Iceberg tables."""

from __future__ import annotations

import argparse
from dataclasses import dataclass
from datetime import date, datetime, timedelta, timezone
from uuid import uuid4

from pyspark.sql import Column, DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    BooleanType,
    DateType,
    DecimalType,
    IntegerType,
    LongType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)
from pyspark.sql.window import Window


SILVER_NAMESPACE = "silver"
GOLD_NAMESPACE = "gold_ecommerce"
PIPELINE_NAME = "gold-offline-tables"
UNKNOWN_SURROGATE_KEY = 0

REQUIRED_SILVER_TABLES = (
    "stg_customers",
    "stg_products",
    "stg_orders",
    "stg_order_items",
    "stg_payments",
)
OPTIONAL_SILVER_TABLES = ("stg_streaming_events",)
DIMENSION_TABLES = (
    "dim_customer",
    "dim_product",
    "dim_date",
    "dim_payment_method",
    "dim_order_status",
)
FACT_AND_OBT_TABLES = (
    "fact_order",
    "fact_order_item",
    "fact_payment_attempt",
    "obt_order_performance",
)
FEATURE_TABLES = (
    "feat_customer_90d",
    "feat_stream_60m",
    "feat_customer_unified",
)


@dataclass(frozen=True)
class SourceTable:
    table_name: str
    identifier: str
    required: bool
    df: DataFrame


@dataclass(frozen=True)
class PipelineArgs:
    profile: str
    catalog: str
    silver_namespace: str
    gold_namespace: str
    backfill_days: int
    as_of_ts: datetime | None
    run_id: str
    require_streaming_silver: bool


@dataclass(frozen=True)
class OutputMetric:
    table_name: str
    identifier: str
    row_count: int


def main() -> None:
    args = _parse_args()
    spark = (
        SparkSession.builder.appName(f"{PIPELINE_NAME}-{args.profile}")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    started_ts = datetime.now(timezone.utc)
    status = "success"
    error_summary = None
    input_tables = 0
    input_rows = 0
    output_tables = 0
    output_rows = 0
    resolved_as_of_ts = args.as_of_ts

    try:
        if args.backfill_days < 0:
            raise ValueError("--backfill-days must be greater than or equal to 0.")

        _create_gold_namespace_and_controls(
            spark=spark,
            catalog=args.catalog,
            gold_namespace=args.gold_namespace,
        )

        sources = _load_silver_sources(
            spark=spark,
            catalog=args.catalog,
            silver_namespace=args.silver_namespace,
            require_streaming_silver=args.require_streaming_silver,
        )
        resolved_as_of_ts = args.as_of_ts or _resolve_as_of_ts(sources)

        quality_rows = _source_quality_rows(
            run_id=args.run_id,
            sources=sources,
            checked_ts=datetime.now(timezone.utc),
        )
        _append_quality_results(
            spark=spark,
            target_table=_identifier(
                args.catalog,
                args.gold_namespace,
                "data_quality_results",
            ),
            rows=quality_rows,
        )

        input_tables = len(sources)
        input_rows = sum(_row_count(source.df) for source in sources)
        dimension_metrics = _build_dimension_tables(
            spark=spark,
            catalog=args.catalog,
            gold_namespace=args.gold_namespace,
            sources=sources,
        )
        fact_and_obt_metrics = _build_fact_and_obt_tables(
            spark=spark,
            catalog=args.catalog,
            gold_namespace=args.gold_namespace,
            sources=sources,
        )
        feature_metrics = _build_feature_tables(
            spark=spark,
            catalog=args.catalog,
            gold_namespace=args.gold_namespace,
            sources=sources,
            as_of_ts=resolved_as_of_ts,
        )
        output_metrics = dimension_metrics + fact_and_obt_metrics + feature_metrics
        output_tables = len(output_metrics)
        output_rows = sum(metric.row_count for metric in output_metrics)
        output_quality_rows = _gold_output_quality_rows(
            spark=spark,
            run_id=args.run_id,
            metrics=output_metrics,
            catalog=args.catalog,
            gold_namespace=args.gold_namespace,
            checked_ts=datetime.now(timezone.utc),
        )
        _append_quality_results(
            spark=spark,
            target_table=_identifier(
                args.catalog,
                args.gold_namespace,
                "data_quality_results",
            ),
            rows=output_quality_rows,
        )

        print(f"Gold namespace ready: {args.catalog}.{args.gold_namespace}")
        print(f"Run id: {args.run_id}")
        print(f"Resolved as_of_ts: {resolved_as_of_ts}")
        print(f"Validated {input_tables} Silver inputs with {input_rows} total rows.")
        for metric in output_metrics:
            print(f"{metric.table_name}: {metric.row_count} rows in {metric.identifier}")
    except Exception as exc:
        status = "failed"
        error_summary = str(exc)[:2000]
        raise
    finally:
        try:
            _create_gold_namespace_and_controls(
                spark=spark,
                catalog=args.catalog,
                gold_namespace=args.gold_namespace,
            )
            _append_run_metadata(
                spark=spark,
                target_table=_identifier(
                    args.catalog,
                    args.gold_namespace,
                    "pipeline_run_metadata",
                ),
                run_id=args.run_id,
                profile=args.profile,
                catalog=args.catalog,
                silver_namespace=args.silver_namespace,
                gold_namespace=args.gold_namespace,
                backfill_days=args.backfill_days,
                as_of_ts=resolved_as_of_ts,
                started_ts=started_ts,
                ended_ts=datetime.now(timezone.utc),
                status=status,
                input_tables=input_tables,
                input_rows=input_rows,
                output_tables=output_tables,
                output_rows=output_rows,
                error_summary=error_summary,
            )
        finally:
            spark.stop()


def _parse_args() -> PipelineArgs:
    parser = argparse.ArgumentParser(
        description="Build Gold-layer batch tables from Silver Iceberg tables."
    )
    parser.add_argument("--profile", default="dev", help="Source profile label for logs.")
    parser.add_argument("--catalog", default="lakehouse", help="Spark Iceberg catalog name.")
    parser.add_argument(
        "--silver-namespace",
        default=SILVER_NAMESPACE,
        help="Namespace containing Silver staging tables.",
    )
    parser.add_argument(
        "--gold-namespace",
        default=GOLD_NAMESPACE,
        help="Namespace for Gold warehouse tables and controls.",
    )
    parser.add_argument(
        "--backfill-days",
        type=int,
        default=1,
        help="Maximum recent-day backfill window for idempotent reruns.",
    )
    parser.add_argument(
        "--as-of-ts",
        default=None,
        help="Optional reference timestamp, for example 2025-12-31T23:59:59.",
    )
    parser.add_argument(
        "--run-id",
        default=None,
        help="Optional stable run id. Defaults to a timestamp and short UUID.",
    )
    parser.add_argument(
        "--require-streaming-silver",
        action="store_true",
        help="Fail if silver.stg_streaming_events is not available.",
    )
    parsed = parser.parse_args()

    profile = str(parsed.profile)
    return PipelineArgs(
        profile=profile,
        catalog=str(parsed.catalog),
        silver_namespace=str(parsed.silver_namespace),
        gold_namespace=str(parsed.gold_namespace),
        backfill_days=int(parsed.backfill_days),
        as_of_ts=_parse_optional_timestamp(parsed.as_of_ts),
        run_id=parsed.run_id or _new_run_id(profile),
        require_streaming_silver=bool(parsed.require_streaming_silver),
    )


def _create_gold_namespace_and_controls(
    *,
    spark: SparkSession,
    catalog: str,
    gold_namespace: str,
) -> None:
    spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {catalog}.{gold_namespace}")
    spark.sql(
        f"""
        CREATE TABLE IF NOT EXISTS {catalog}.{gold_namespace}.pipeline_run_metadata (
            run_id STRING,
            pipeline_name STRING,
            profile STRING,
            catalog_name STRING,
            silver_namespace STRING,
            gold_namespace STRING,
            backfill_days INT,
            as_of_ts TIMESTAMP,
            started_ts TIMESTAMP,
            ended_ts TIMESTAMP,
            status STRING,
            input_tables INT,
            input_rows BIGINT,
            output_tables INT,
            output_rows BIGINT,
            error_summary STRING
        ) USING iceberg
        """
    )
    spark.sql(
        f"""
        CREATE TABLE IF NOT EXISTS {catalog}.{gold_namespace}.data_quality_results (
            run_id STRING,
            check_name STRING,
            table_name STRING,
            check_status STRING,
            observed_value STRING,
            threshold_value STRING,
            details STRING,
            checked_ts TIMESTAMP
        ) USING iceberg
        """
    )
    _create_dimension_tables(spark=spark, catalog=catalog, gold_namespace=gold_namespace)
    _create_fact_and_obt_tables(spark=spark, catalog=catalog, gold_namespace=gold_namespace)
    _create_feature_tables(spark=spark, catalog=catalog, gold_namespace=gold_namespace)


def _create_dimension_tables(
    *,
    spark: SparkSession,
    catalog: str,
    gold_namespace: str,
) -> None:
    spark.sql(
        f"""
        CREATE TABLE IF NOT EXISTS {catalog}.{gold_namespace}.dim_customer (
            customer_key BIGINT,
            customer_id STRING,
            signup_ts TIMESTAMP,
            country STRING,
            segment STRING,
            marketing_opt_in BOOLEAN,
            valid_from_ts TIMESTAMP,
            valid_to_ts TIMESTAMP,
            is_current BOOLEAN,
            gold_processed_ts TIMESTAMP
        ) USING iceberg
        """
    )
    spark.sql(
        f"""
        CREATE TABLE IF NOT EXISTS {catalog}.{gold_namespace}.dim_product (
            product_key BIGINT,
            product_id STRING,
            category STRING,
            brand STRING,
            base_price DECIMAL(12, 2),
            is_active BOOLEAN,
            created_ts TIMESTAMP,
            valid_from_ts TIMESTAMP,
            valid_to_ts TIMESTAMP,
            is_current BOOLEAN,
            gold_processed_ts TIMESTAMP
        ) USING iceberg
        """
    )
    spark.sql(
        f"""
        CREATE TABLE IF NOT EXISTS {catalog}.{gold_namespace}.dim_date (
            date_key INT,
            calendar_date DATE,
            day_of_week INT,
            month INT,
            year INT,
            is_weekend BOOLEAN,
            gold_processed_ts TIMESTAMP
        ) USING iceberg
        """
    )
    spark.sql(
        f"""
        CREATE TABLE IF NOT EXISTS {catalog}.{gold_namespace}.dim_payment_method (
            payment_method_key BIGINT,
            payment_method STRING,
            gold_processed_ts TIMESTAMP
        ) USING iceberg
        """
    )
    spark.sql(
        f"""
        CREATE TABLE IF NOT EXISTS {catalog}.{gold_namespace}.dim_order_status (
            order_status_key BIGINT,
            order_status STRING,
            gold_processed_ts TIMESTAMP
        ) USING iceberg
        """
    )


def _create_fact_and_obt_tables(
    *,
    spark: SparkSession,
    catalog: str,
    gold_namespace: str,
) -> None:
    spark.sql(
        f"""
        CREATE TABLE IF NOT EXISTS {catalog}.{gold_namespace}.fact_order (
            order_id STRING,
            customer_id STRING,
            customer_key BIGINT,
            order_date_key INT,
            order_status_key BIGINT,
            order_timestamp TIMESTAMP,
            order_status STRING,
            shipping_city STRING,
            shipping_method STRING,
            coupon_code STRING,
            order_gross_amount DECIMAL(18, 2),
            order_discount_amount DECIMAL(18, 2),
            order_net_amount DECIMAL(18, 2),
            item_count INT,
            gold_processed_ts TIMESTAMP
        ) USING iceberg
        """
    )


def _create_feature_tables(
    *,
    spark: SparkSession,
    catalog: str,
    gold_namespace: str,
) -> None:
    spark.sql(
        f"""
        CREATE TABLE IF NOT EXISTS {catalog}.{gold_namespace}.feat_customer_90d (
            customer_id STRING,
            event_timestamp TIMESTAMP,
            created_ts TIMESTAMP,
            f_customer_total_orders_90d BIGINT,
            f_customer_avg_order_value_90d DECIMAL(18, 2),
            f_customer_distinct_categories_90d BIGINT,
            gold_processed_ts TIMESTAMP
        ) USING iceberg
        """
    )
    spark.sql(
        f"""
        CREATE TABLE IF NOT EXISTS {catalog}.{gold_namespace}.feat_stream_60m (
            customer_id STRING,
            event_timestamp TIMESTAMP,
            created_ts TIMESTAMP,
            f_stream_views_30m BIGINT,
            f_stream_add_to_cart_30m BIGINT,
            f_stream_cart_to_purchase_ratio_60m DECIMAL(18, 4),
            gold_processed_ts TIMESTAMP
        ) USING iceberg
        """
    )
    spark.sql(
        f"""
        CREATE TABLE IF NOT EXISTS {catalog}.{gold_namespace}.feat_customer_unified (
            customer_id STRING,
            event_timestamp TIMESTAMP,
            created_ts TIMESTAMP,
            f_customer_total_orders_90d BIGINT,
            f_customer_avg_order_value_90d DECIMAL(18, 2),
            f_customer_distinct_categories_90d BIGINT,
            f_stream_views_30m BIGINT,
            f_stream_add_to_cart_30m BIGINT,
            f_stream_cart_to_purchase_ratio_60m DECIMAL(18, 4),
            gold_processed_ts TIMESTAMP
        ) USING iceberg
        """
    )
    spark.sql(
        f"""
        CREATE TABLE IF NOT EXISTS {catalog}.{gold_namespace}.fact_order_item (
            order_item_id STRING,
            order_id STRING,
            customer_id STRING,
            product_id STRING,
            customer_key BIGINT,
            product_key BIGINT,
            order_date_key INT,
            quantity INT,
            unit_price DECIMAL(12, 2),
            discount_amount DECIMAL(12, 2),
            line_net_amount DECIMAL(18, 2),
            gold_processed_ts TIMESTAMP
        ) USING iceberg
        """
    )
    spark.sql(
        f"""
        CREATE TABLE IF NOT EXISTS {catalog}.{gold_namespace}.fact_payment_attempt (
            payment_id STRING,
            order_id STRING,
            customer_id STRING,
            customer_key BIGINT,
            payment_date_key INT,
            payment_method_key BIGINT,
            payment_timestamp TIMESTAMP,
            payment_method STRING,
            payment_status STRING,
            amount DECIMAL(18, 2),
            is_payment_success INT,
            is_payment_failed INT,
            gold_processed_ts TIMESTAMP
        ) USING iceberg
        """
    )
    spark.sql(
        f"""
        CREATE TABLE IF NOT EXISTS {catalog}.{gold_namespace}.obt_order_performance (
            order_id STRING,
            customer_id STRING,
            order_timestamp TIMESTAMP,
            order_date_key INT,
            country STRING,
            segment STRING,
            order_status STRING,
            total_quantity INT,
            order_net_amount DECIMAL(18, 2),
            payment_status_last STRING,
            payment_method_last STRING,
            shipping_city STRING,
            shipping_method STRING,
            coupon_code STRING,
            distinct_products INT,
            distinct_categories INT,
            gold_processed_ts TIMESTAMP
        ) USING iceberg
        """
    )


def _load_silver_sources(
    *,
    spark: SparkSession,
    catalog: str,
    silver_namespace: str,
    require_streaming_silver: bool,
) -> list[SourceTable]:
    sources = [
        _read_required_table(spark, catalog, silver_namespace, table_name)
        for table_name in REQUIRED_SILVER_TABLES
    ]

    for table_name in OPTIONAL_SILVER_TABLES:
        optional = _read_optional_table(
            spark,
            catalog,
            silver_namespace,
            table_name,
            required=require_streaming_silver,
        )
        if optional is not None:
            sources.append(optional)

    return sources


def _read_required_table(
    spark: SparkSession,
    catalog: str,
    namespace: str,
    table_name: str,
) -> SourceTable:
    identifier = _identifier(catalog, namespace, table_name)
    try:
        return SourceTable(
            table_name=table_name,
            identifier=identifier,
            required=True,
            df=spark.read.table(identifier),
        )
    except Exception as exc:
        raise RuntimeError(
            f"Could not read required Silver table {identifier}. "
            "Run `just silver-offline dev` first."
        ) from exc


def _read_optional_table(
    spark: SparkSession,
    catalog: str,
    namespace: str,
    table_name: str,
    *,
    required: bool,
) -> SourceTable | None:
    identifier = _identifier(catalog, namespace, table_name)
    try:
        return SourceTable(
            table_name=table_name,
            identifier=identifier,
            required=required,
            df=spark.read.table(identifier),
        )
    except Exception as exc:
        if required:
            raise RuntimeError(
                f"Could not read required Silver streaming table {identifier}. "
                "Run `just silver-streaming` before requiring streaming Silver."
            ) from exc
        print(f"Optional Silver table not available yet, skipping: {identifier}")
        return None


def _resolve_as_of_ts(sources: list[SourceTable]) -> datetime:
    timestamp_candidates: list[datetime] = []
    timestamp_columns = {
        "stg_orders": "order_timestamp",
        "stg_payments": "payment_timestamp",
        "stg_streaming_events": "event_timestamp",
    }

    for source in sources:
        timestamp_column = timestamp_columns.get(source.table_name)
        if timestamp_column is None or timestamp_column not in source.df.columns:
            continue
        row = source.df.select(
            F.max(F.col(timestamp_column).cast("timestamp")).alias("max_ts")
        ).first()
        if row is not None and row["max_ts"] is not None:
            timestamp_candidates.append(row["max_ts"])

    if not timestamp_candidates:
        return datetime.now(timezone.utc)
    return max(timestamp_candidates)


def _source_quality_rows(
    *,
    run_id: str,
    sources: list[SourceTable],
    checked_ts: datetime,
) -> list[tuple[str, str, str, str, str, str, str, datetime]]:
    rows = []
    for source in sources:
        count = _row_count(source.df)
        rows.append(
            (
                run_id,
                "source_table_readable",
                source.identifier,
                "pass",
                "readable",
                "readable",
                "Silver input table could be read by the Gold Spark job.",
                checked_ts,
            )
        )
        rows.append(
            (
                run_id,
                "source_table_non_empty",
                source.identifier,
                "pass" if count > 0 else "warn",
                str(count),
                "> 0",
                "Required Gold input should contain records before modeling.",
                checked_ts,
            )
        )
    return rows


def _build_dimension_tables(
    *,
    spark: SparkSession,
    catalog: str,
    gold_namespace: str,
    sources: list[SourceTable],
) -> list[OutputMetric]:
    source_by_name = {source.table_name: source.df for source in sources}
    metrics = [
        _build_dim_customer(
            spark=spark,
            target_table=_identifier(catalog, gold_namespace, "dim_customer"),
            customers=source_by_name["stg_customers"],
        ),
        _build_dim_product(
            spark=spark,
            target_table=_identifier(catalog, gold_namespace, "dim_product"),
            products=source_by_name["stg_products"],
        ),
        _build_dim_date(
            spark=spark,
            target_table=_identifier(catalog, gold_namespace, "dim_date"),
            sources=sources,
        ),
        _build_dim_payment_method(
            spark=spark,
            target_table=_identifier(catalog, gold_namespace, "dim_payment_method"),
            payments=source_by_name["stg_payments"],
        ),
        _build_dim_order_status(
            spark=spark,
            target_table=_identifier(catalog, gold_namespace, "dim_order_status"),
            orders=source_by_name["stg_orders"],
        ),
    ]
    return metrics


def _build_dim_customer(
    *,
    spark: SparkSession,
    target_table: str,
    customers: DataFrame,
) -> OutputMetric:
    columns = [
        "customer_key",
        "customer_id",
        "signup_ts",
        "country",
        "segment",
        "marketing_opt_in",
        "valid_from_ts",
        "valid_to_ts",
        "is_current",
        "gold_processed_ts",
    ]
    source_df = (
        customers.where(F.col("customer_id").isNotNull())
        .select(
            deterministic_surrogate_key("customer_id").alias("customer_key"),
            F.col("customer_id"),
            F.col("signup_ts").cast("timestamp").alias("signup_ts"),
            F.col("country"),
            F.col("segment"),
            F.col("marketing_opt_in").cast("boolean").alias("marketing_opt_in"),
            F.coalesce(F.col("signup_ts").cast("timestamp"), F.current_timestamp()).alias(
                "valid_from_ts"
            ),
            F.lit(None).cast("timestamp").alias("valid_to_ts"),
            F.lit(True).cast("boolean").alias("is_current"),
            F.current_timestamp().alias("gold_processed_ts"),
        )
        .dropDuplicates(["customer_key"])
    )
    unknown_df = spark.createDataFrame(
        [
            (
                UNKNOWN_SURROGATE_KEY,
                "UNKNOWN",
                None,
                "UNKNOWN",
                "unknown",
                None,
                None,
                None,
                True,
                datetime.now(timezone.utc),
            )
        ],
        _dim_customer_schema(),
    )
    return _merge_and_count(
        spark=spark,
        target_table=target_table,
        source_df=unknown_df.unionByName(source_df),
        merge_condition="target.customer_key = source.customer_key",
        columns=columns,
        table_name="dim_customer",
    )


def _build_dim_product(
    *,
    spark: SparkSession,
    target_table: str,
    products: DataFrame,
) -> OutputMetric:
    columns = [
        "product_key",
        "product_id",
        "category",
        "brand",
        "base_price",
        "is_active",
        "created_ts",
        "valid_from_ts",
        "valid_to_ts",
        "is_current",
        "gold_processed_ts",
    ]
    source_df = (
        products.where(F.col("product_id").isNotNull())
        .select(
            deterministic_surrogate_key("product_id").alias("product_key"),
            F.col("product_id"),
            F.col("category"),
            F.col("brand"),
            F.col("base_price").cast("decimal(12,2)").alias("base_price"),
            F.col("is_active").cast("boolean").alias("is_active"),
            F.col("created_ts").cast("timestamp").alias("created_ts"),
            F.coalesce(F.col("created_ts").cast("timestamp"), F.current_timestamp()).alias(
                "valid_from_ts"
            ),
            F.lit(None).cast("timestamp").alias("valid_to_ts"),
            F.lit(True).cast("boolean").alias("is_current"),
            F.current_timestamp().alias("gold_processed_ts"),
        )
        .dropDuplicates(["product_key"])
    )
    unknown_df = spark.createDataFrame(
        [
            (
                UNKNOWN_SURROGATE_KEY,
                "UNKNOWN",
                "unknown",
                "unknown",
                None,
                None,
                None,
                None,
                None,
                True,
                datetime.now(timezone.utc),
            )
        ],
        _dim_product_schema(),
    )
    return _merge_and_count(
        spark=spark,
        target_table=target_table,
        source_df=unknown_df.unionByName(source_df),
        merge_condition="target.product_key = source.product_key",
        columns=columns,
        table_name="dim_product",
    )


def _build_dim_date(
    *,
    spark: SparkSession,
    target_table: str,
    sources: list[SourceTable],
) -> OutputMetric:
    columns = [
        "date_key",
        "calendar_date",
        "day_of_week",
        "month",
        "year",
        "is_weekend",
        "gold_processed_ts",
    ]
    min_date, max_date = _resolve_date_bounds(sources)
    date_rows = (
        spark.sql(
            f"""
            SELECT EXPLODE(
                SEQUENCE(
                    TO_DATE('{min_date.isoformat()}'),
                    TO_DATE('{max_date.isoformat()}'),
                    INTERVAL 1 DAY
                )
            ) AS calendar_date
            """
        )
        .select(
            F.date_format(F.col("calendar_date"), "yyyyMMdd").cast("int").alias("date_key"),
            F.col("calendar_date").cast("date").alias("calendar_date"),
            F.dayofweek(F.col("calendar_date")).cast("int").alias("day_of_week"),
            F.month(F.col("calendar_date")).cast("int").alias("month"),
            F.year(F.col("calendar_date")).cast("int").alias("year"),
            F.dayofweek(F.col("calendar_date")).isin([1, 7]).alias("is_weekend"),
            F.current_timestamp().alias("gold_processed_ts"),
        )
        .dropDuplicates(["date_key"])
    )
    unknown_df = spark.createDataFrame(
        [
            (
                UNKNOWN_SURROGATE_KEY,
                None,
                None,
                None,
                None,
                None,
                datetime.now(timezone.utc),
            )
        ],
        _dim_date_schema(),
    )
    return _merge_and_count(
        spark=spark,
        target_table=target_table,
        source_df=unknown_df.unionByName(date_rows),
        merge_condition="target.date_key = source.date_key",
        columns=columns,
        table_name="dim_date",
    )


def _build_dim_payment_method(
    *,
    spark: SparkSession,
    target_table: str,
    payments: DataFrame,
) -> OutputMetric:
    columns = ["payment_method_key", "payment_method", "gold_processed_ts"]
    source_df = (
        payments.where(F.col("payment_method").isNotNull())
        .select(
            deterministic_surrogate_key("payment_method").alias("payment_method_key"),
            F.col("payment_method"),
            F.current_timestamp().alias("gold_processed_ts"),
        )
        .dropDuplicates(["payment_method_key"])
    )
    unknown_df = spark.createDataFrame(
        [(UNKNOWN_SURROGATE_KEY, "unknown", datetime.now(timezone.utc))],
        _dim_payment_method_schema(),
    )
    return _merge_and_count(
        spark=spark,
        target_table=target_table,
        source_df=unknown_df.unionByName(source_df),
        merge_condition="target.payment_method_key = source.payment_method_key",
        columns=columns,
        table_name="dim_payment_method",
    )


def _build_dim_order_status(
    *,
    spark: SparkSession,
    target_table: str,
    orders: DataFrame,
) -> OutputMetric:
    columns = ["order_status_key", "order_status", "gold_processed_ts"]
    source_df = (
        orders.where(F.col("status").isNotNull())
        .select(
            deterministic_surrogate_key("status").alias("order_status_key"),
            F.col("status").alias("order_status"),
            F.current_timestamp().alias("gold_processed_ts"),
        )
        .dropDuplicates(["order_status_key"])
    )
    unknown_df = spark.createDataFrame(
        [(UNKNOWN_SURROGATE_KEY, "unknown", datetime.now(timezone.utc))],
        _dim_order_status_schema(),
    )
    return _merge_and_count(
        spark=spark,
        target_table=target_table,
        source_df=unknown_df.unionByName(source_df),
        merge_condition="target.order_status_key = source.order_status_key",
        columns=columns,
        table_name="dim_order_status",
    )


def _merge_and_count(
    *,
    spark: SparkSession,
    target_table: str,
    source_df: DataFrame,
    merge_condition: str,
    columns: list[str],
    table_name: str,
) -> OutputMetric:
    merge_into_iceberg_table(
        spark=spark,
        source_df=source_df,
        target_table=target_table,
        merge_condition=merge_condition,
        columns=columns,
        temp_view=f"_{table_name}_merge_source",
    )
    return OutputMetric(
        table_name=table_name,
        identifier=target_table,
        row_count=_row_count(spark.read.table(target_table)),
    )


def _merge_feature_and_count(
    *,
    spark: SparkSession,
    target_table: str,
    source_df: DataFrame,
    merge_condition: str,
    columns: list[str],
    table_name: str,
) -> OutputMetric:
    merge_into_iceberg_table(
        spark=spark,
        source_df=source_df,
        target_table=target_table,
        merge_condition=merge_condition,
        columns=columns,
        temp_view=f"_{table_name}_merge_source",
    )
    _deduplicate_feature_table(
        spark=spark,
        target_table=target_table,
        table_name=table_name,
        columns=columns,
    )
    return OutputMetric(
        table_name=table_name,
        identifier=target_table,
        row_count=_row_count(spark.read.table(target_table)),
    )


def _deduplicate_feature_table(
    *,
    spark: SparkSession,
    target_table: str,
    table_name: str,
    columns: list[str],
) -> None:
    temp_table = f"{target_table}__dedup_{uuid4().hex[:8]}"
    selected_columns = ", ".join(columns)
    try:
        spark.sql(
            f"""
            CREATE TABLE {temp_table} USING iceberg AS
            SELECT {selected_columns}
            FROM (
                SELECT
                    {selected_columns},
                    ROW_NUMBER() OVER (
                        PARTITION BY customer_id, event_timestamp
                        ORDER BY created_ts DESC NULLS LAST,
                            gold_processed_ts DESC NULLS LAST
                    ) AS _feature_row_number
                FROM {target_table}
            ) AS ranked
            WHERE _feature_row_number = 1
            """
        )
        spark.sql(
            f"""
            CREATE OR REPLACE TABLE {target_table} USING iceberg AS
            SELECT {selected_columns}
            FROM {temp_table}
            """
        )
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {temp_table}")


def _resolve_date_bounds(sources: list[SourceTable]) -> tuple[date, date]:
    date_candidates = []
    timestamp_columns = {
        "stg_orders": "order_timestamp",
        "stg_payments": "payment_timestamp",
        "stg_streaming_events": "event_timestamp",
    }
    for source in sources:
        timestamp_column = timestamp_columns.get(source.table_name)
        if timestamp_column is None or timestamp_column not in source.df.columns:
            continue
        row = source.df.select(
            F.min(F.to_date(F.col(timestamp_column))).alias("min_date"),
            F.max(F.to_date(F.col(timestamp_column))).alias("max_date"),
        ).first()
        if row is not None and row["min_date"] is not None and row["max_date"] is not None:
            date_candidates.append((row["min_date"], row["max_date"]))

    if not date_candidates:
        today = datetime.now(timezone.utc).date()
        return today, today

    return (
        min(candidate[0] for candidate in date_candidates),
        max(candidate[1] for candidate in date_candidates),
    )


def _gold_output_quality_rows(
    *,
    spark: SparkSession,
    run_id: str,
    metrics: list[OutputMetric],
    catalog: str,
    gold_namespace: str,
    checked_ts: datetime,
) -> list[tuple[str, str, str, str, str, str, str, datetime]]:
    rows = []
    for metric in metrics:
        rows.append(
            (
                run_id,
                "gold_output_table_non_empty",
                metric.identifier,
                "pass" if metric.row_count > 0 else "fail",
                str(metric.row_count),
                "> 0",
                "Gold output table should contain generated rows.",
                checked_ts,
            )
        )
    uniqueness_checks = (
        ("fact_order_unique_order_id", "fact_order", ["order_id"]),
        ("fact_order_item_unique_order_item_id", "fact_order_item", ["order_item_id"]),
        ("fact_payment_attempt_unique_payment_id", "fact_payment_attempt", ["payment_id"]),
        ("obt_order_performance_unique_order_id", "obt_order_performance", ["order_id"]),
        (
            "feat_customer_90d_unique_customer_timestamp",
            "feat_customer_90d",
            ["customer_id", "event_timestamp"],
        ),
        (
            "feat_stream_60m_unique_customer_timestamp",
            "feat_stream_60m",
            ["customer_id", "event_timestamp"],
        ),
        (
            "feat_customer_unified_unique_customer_timestamp",
            "feat_customer_unified",
            ["customer_id", "event_timestamp"],
        ),
    )
    for check_name, table_name, keys in uniqueness_checks:
        table_identifier = _identifier(catalog, gold_namespace, table_name)
        duplicate_count = _duplicate_row_count(spark.read.table(table_identifier), keys)
        rows.append(
            (
                run_id,
                check_name,
                table_identifier,
                "pass" if duplicate_count == 0 else "fail",
                str(duplicate_count),
                "0",
                f"Gold table should be unique by {', '.join(keys)}.",
                checked_ts,
            )
        )

    fact_order = spark.read.table(_identifier(catalog, gold_namespace, "fact_order"))
    fact_order_item = spark.read.table(
        _identifier(catalog, gold_namespace, "fact_order_item")
    )
    max_order_delta = _max_order_total_delta(
        fact_order=fact_order,
        fact_order_item=fact_order_item,
    )
    rows.append(
        (
            run_id,
            "fact_order_total_matches_items",
            _identifier(catalog, gold_namespace, "fact_order"),
            "pass" if max_order_delta <= 0.01 else "fail",
            f"{max_order_delta:.2f}",
            "<= 0.01",
            "fact_order.order_net_amount should match summed fact_order_item.line_net_amount.",
            checked_ts,
        )
    )
    return rows


def _build_fact_and_obt_tables(
    *,
    spark: SparkSession,
    catalog: str,
    gold_namespace: str,
    sources: list[SourceTable],
) -> list[OutputMetric]:
    source_by_name = {source.table_name: source.df for source in sources}
    orders = source_by_name["stg_orders"]
    order_items = _deduplicate_order_items_for_gold(source_by_name["stg_order_items"])
    payments = source_by_name["stg_payments"]
    products = source_by_name["stg_products"]

    metrics = [
        _build_fact_order(
            spark=spark,
            catalog=catalog,
            gold_namespace=gold_namespace,
            target_table=_identifier(catalog, gold_namespace, "fact_order"),
            orders=orders,
            deduplicated_order_items=order_items,
        ),
        _build_fact_order_item(
            spark=spark,
            catalog=catalog,
            gold_namespace=gold_namespace,
            target_table=_identifier(catalog, gold_namespace, "fact_order_item"),
            orders=orders,
            deduplicated_order_items=order_items,
        ),
        _build_fact_payment_attempt(
            spark=spark,
            catalog=catalog,
            gold_namespace=gold_namespace,
            target_table=_identifier(catalog, gold_namespace, "fact_payment_attempt"),
            orders=orders,
            payments=payments,
        ),
        _build_obt_order_performance(
            spark=spark,
            target_table=_identifier(catalog, gold_namespace, "obt_order_performance"),
            fact_order=spark.read.table(_identifier(catalog, gold_namespace, "fact_order")),
            fact_payment=spark.read.table(
                _identifier(catalog, gold_namespace, "fact_payment_attempt")
            ),
            deduplicated_order_items=order_items,
            products=products,
            dim_customer=spark.read.table(
                _identifier(catalog, gold_namespace, "dim_customer")
            ),
        ),
    ]
    return metrics


def _build_fact_order(
    *,
    spark: SparkSession,
    catalog: str,
    gold_namespace: str,
    target_table: str,
    orders: DataFrame,
    deduplicated_order_items: DataFrame,
) -> OutputMetric:
    columns = [
        "order_id",
        "customer_id",
        "customer_key",
        "order_date_key",
        "order_status_key",
        "order_timestamp",
        "order_status",
        "shipping_city",
        "shipping_method",
        "coupon_code",
        "order_gross_amount",
        "order_discount_amount",
        "order_net_amount",
        "item_count",
        "gold_processed_ts",
    ]
    item_agg = _order_item_amounts(deduplicated_order_items)
    dim_customer = spark.read.table(_identifier(catalog, gold_namespace, "dim_customer"))
    dim_order_status = spark.read.table(
        _identifier(catalog, gold_namespace, "dim_order_status")
    )

    source_df = (
        orders.alias("o")
        .join(item_agg.alias("i"), "order_id", "left")
        .join(
            dim_customer.where(F.col("is_current")).select("customer_id", "customer_key").alias("dc"),
            F.col("o.customer_id") == F.col("dc.customer_id"),
            "left",
        )
        .join(
            dim_order_status.select("order_status", "order_status_key").alias("dos"),
            F.col("o.status") == F.col("dos.order_status"),
            "left",
        )
        .select(
            F.col("o.order_id"),
            F.col("o.customer_id"),
            F.coalesce(F.col("dc.customer_key"), F.lit(UNKNOWN_SURROGATE_KEY)).cast(
                "bigint"
            ).alias("customer_key"),
            _date_key_from_timestamp("o.order_timestamp").alias("order_date_key"),
            F.coalesce(F.col("dos.order_status_key"), F.lit(UNKNOWN_SURROGATE_KEY)).cast(
                "bigint"
            ).alias("order_status_key"),
            F.col("o.order_timestamp").cast("timestamp").alias("order_timestamp"),
            F.col("o.status").alias("order_status"),
            F.col("o.shipping_city"),
            F.col("o.shipping_method"),
            F.col("o.coupon_code"),
            F.coalesce(F.col("i.order_gross_amount"), F.lit(0)).cast("decimal(18,2)").alias(
                "order_gross_amount"
            ),
            F.coalesce(F.col("i.order_discount_amount"), F.lit(0))
            .cast("decimal(18,2)")
            .alias("order_discount_amount"),
            F.coalesce(F.col("i.order_net_amount"), F.lit(0)).cast("decimal(18,2)").alias(
                "order_net_amount"
            ),
            F.coalesce(F.col("i.item_count"), F.lit(0)).cast("int").alias("item_count"),
            F.current_timestamp().alias("gold_processed_ts"),
        )
        .where(F.col("order_id").isNotNull())
        .dropDuplicates(["order_id"])
    )
    return _merge_and_count(
        spark=spark,
        target_table=target_table,
        source_df=source_df,
        merge_condition="target.order_id = source.order_id",
        columns=columns,
        table_name="fact_order",
    )


def _build_fact_order_item(
    *,
    spark: SparkSession,
    catalog: str,
    gold_namespace: str,
    target_table: str,
    orders: DataFrame,
    deduplicated_order_items: DataFrame,
) -> OutputMetric:
    columns = [
        "order_item_id",
        "order_id",
        "customer_id",
        "product_id",
        "customer_key",
        "product_key",
        "order_date_key",
        "quantity",
        "unit_price",
        "discount_amount",
        "line_net_amount",
        "gold_processed_ts",
    ]
    dim_customer = spark.read.table(_identifier(catalog, gold_namespace, "dim_customer"))
    dim_product = spark.read.table(_identifier(catalog, gold_namespace, "dim_product"))

    source_df = (
        deduplicated_order_items.alias("oi")
        .join(
            orders.select("order_id", "customer_id", "order_timestamp").alias("o"),
            "order_id",
            "left",
        )
        .join(
            dim_customer.where(F.col("is_current")).select("customer_id", "customer_key").alias("dc"),
            F.col("o.customer_id") == F.col("dc.customer_id"),
            "left",
        )
        .join(
            dim_product.where(F.col("is_current")).select("product_id", "product_key").alias("dp"),
            F.col("oi.product_id") == F.col("dp.product_id"),
            "left",
        )
        .select(
            F.col("oi.order_item_id"),
            F.col("oi.order_id"),
            F.col("o.customer_id"),
            F.col("oi.product_id"),
            F.coalesce(F.col("dc.customer_key"), F.lit(UNKNOWN_SURROGATE_KEY)).cast(
                "bigint"
            ).alias("customer_key"),
            F.coalesce(F.col("dp.product_key"), F.lit(UNKNOWN_SURROGATE_KEY)).cast(
                "bigint"
            ).alias("product_key"),
            _date_key_from_timestamp("o.order_timestamp").alias("order_date_key"),
            F.col("oi.quantity").cast("int").alias("quantity"),
            F.col("oi.unit_price").cast("decimal(12,2)").alias("unit_price"),
            F.col("oi.discount_amount").cast("decimal(12,2)").alias("discount_amount"),
            F.col("oi.line_net_amount").cast("decimal(18,2)").alias("line_net_amount"),
            F.current_timestamp().alias("gold_processed_ts"),
        )
        .where(F.col("order_item_id").isNotNull())
        .dropDuplicates(["order_item_id"])
    )
    return _merge_and_count(
        spark=spark,
        target_table=target_table,
        source_df=source_df,
        merge_condition="target.order_item_id = source.order_item_id",
        columns=columns,
        table_name="fact_order_item",
    )


def _build_fact_payment_attempt(
    *,
    spark: SparkSession,
    catalog: str,
    gold_namespace: str,
    target_table: str,
    orders: DataFrame,
    payments: DataFrame,
) -> OutputMetric:
    columns = [
        "payment_id",
        "order_id",
        "customer_id",
        "customer_key",
        "payment_date_key",
        "payment_method_key",
        "payment_timestamp",
        "payment_method",
        "payment_status",
        "amount",
        "is_payment_success",
        "is_payment_failed",
        "gold_processed_ts",
    ]
    dim_customer = spark.read.table(_identifier(catalog, gold_namespace, "dim_customer"))
    dim_payment_method = spark.read.table(
        _identifier(catalog, gold_namespace, "dim_payment_method")
    )

    source_df = (
        payments.alias("p")
        .join(orders.select("order_id", "customer_id").alias("o"), "order_id", "left")
        .join(
            dim_customer.where(F.col("is_current")).select("customer_id", "customer_key").alias("dc"),
            F.col("o.customer_id") == F.col("dc.customer_id"),
            "left",
        )
        .join(
            dim_payment_method.select("payment_method", "payment_method_key").alias("dpm"),
            F.col("p.payment_method") == F.col("dpm.payment_method"),
            "left",
        )
        .select(
            F.col("p.payment_id"),
            F.col("p.order_id"),
            F.col("o.customer_id"),
            F.coalesce(F.col("dc.customer_key"), F.lit(UNKNOWN_SURROGATE_KEY)).cast(
                "bigint"
            ).alias("customer_key"),
            _date_key_from_timestamp("p.payment_timestamp").alias("payment_date_key"),
            F.coalesce(F.col("dpm.payment_method_key"), F.lit(UNKNOWN_SURROGATE_KEY))
            .cast("bigint")
            .alias("payment_method_key"),
            F.col("p.payment_timestamp").cast("timestamp").alias("payment_timestamp"),
            F.col("p.payment_method"),
            F.col("p.payment_status"),
            F.col("p.amount").cast("decimal(18,2)").alias("amount"),
            F.when(F.col("p.payment_status") == "success", F.lit(1))
            .otherwise(F.lit(0))
            .cast("int")
            .alias("is_payment_success"),
            F.when(F.col("p.payment_status") == "failed", F.lit(1))
            .otherwise(F.lit(0))
            .cast("int")
            .alias("is_payment_failed"),
            F.current_timestamp().alias("gold_processed_ts"),
        )
        .where(F.col("payment_id").isNotNull())
        .dropDuplicates(["payment_id"])
    )
    return _merge_and_count(
        spark=spark,
        target_table=target_table,
        source_df=source_df,
        merge_condition="target.payment_id = source.payment_id",
        columns=columns,
        table_name="fact_payment_attempt",
    )


def _build_obt_order_performance(
    *,
    spark: SparkSession,
    target_table: str,
    fact_order: DataFrame,
    fact_payment: DataFrame,
    deduplicated_order_items: DataFrame,
    products: DataFrame,
    dim_customer: DataFrame,
) -> OutputMetric:
    columns = [
        "order_id",
        "customer_id",
        "order_timestamp",
        "order_date_key",
        "country",
        "segment",
        "order_status",
        "total_quantity",
        "order_net_amount",
        "payment_status_last",
        "payment_method_last",
        "shipping_city",
        "shipping_method",
        "coupon_code",
        "distinct_products",
        "distinct_categories",
        "gold_processed_ts",
    ]
    item_rollup = (
        deduplicated_order_items.alias("oi")
        .join(products.select("product_id", "category").alias("p"), "product_id", "left")
        .groupBy("order_id")
        .agg(
            F.sum(F.col("quantity")).cast("int").alias("total_quantity"),
            F.countDistinct(F.col("product_id")).cast("int").alias("distinct_products"),
            F.countDistinct(F.col("category")).cast("int").alias("distinct_categories"),
        )
    )
    payment_window = Window.partitionBy("order_id").orderBy(
        F.col("payment_timestamp").desc_nulls_last(),
        F.col("payment_id").desc_nulls_last(),
    )
    payment_last = (
        fact_payment.withColumn("_payment_rank", F.row_number().over(payment_window))
        .where(F.col("_payment_rank") == 1)
        .select(
            "order_id",
            F.col("payment_status").alias("payment_status_last"),
            F.col("payment_method").alias("payment_method_last"),
        )
    )
    customer_current = dim_customer.where(F.col("is_current")).select(
        "customer_key",
        "customer_id",
        "country",
        "segment",
    )

    source_df = (
        fact_order.alias("fo")
        .join(customer_current.alias("dc"), "customer_key", "left")
        .join(item_rollup.alias("ir"), "order_id", "left")
        .join(payment_last.alias("pl"), "order_id", "left")
        .select(
            F.col("fo.order_id"),
            F.coalesce(F.col("fo.customer_id"), F.col("dc.customer_id")).alias(
                "customer_id"
            ),
            F.col("fo.order_timestamp"),
            F.col("fo.order_date_key"),
            F.col("dc.country"),
            F.col("dc.segment"),
            F.col("fo.order_status"),
            F.coalesce(F.col("ir.total_quantity"), F.col("fo.item_count"), F.lit(0))
            .cast("int")
            .alias("total_quantity"),
            F.col("fo.order_net_amount"),
            F.col("pl.payment_status_last"),
            F.col("pl.payment_method_last"),
            F.col("fo.shipping_city"),
            F.col("fo.shipping_method"),
            F.col("fo.coupon_code"),
            F.coalesce(F.col("ir.distinct_products"), F.lit(0))
            .cast("int")
            .alias("distinct_products"),
            F.coalesce(F.col("ir.distinct_categories"), F.lit(0))
            .cast("int")
            .alias("distinct_categories"),
            F.current_timestamp().alias("gold_processed_ts"),
        )
        .where(F.col("order_id").isNotNull())
        .dropDuplicates(["order_id"])
    )
    return _merge_and_count(
        spark=spark,
        target_table=target_table,
        source_df=source_df,
        merge_condition="target.order_id = source.order_id",
        columns=columns,
        table_name="obt_order_performance",
    )


def _deduplicate_order_items_for_gold(order_items: DataFrame) -> DataFrame:
    business_key = ["order_id", "product_id", "quantity", "unit_price"]
    window = Window.partitionBy(*business_key).orderBy(
        F.col("order_item_id").asc_nulls_last(),
        F.col("ingest_ts").desc_nulls_last(),
        F.col("batch_id").desc_nulls_last(),
    )
    return (
        order_items.where(_all_not_null(business_key))
        .withColumn("_gold_item_row_number", F.row_number().over(window))
        .where(F.col("_gold_item_row_number") == 1)
        .drop("_gold_item_row_number")
        .select(
            F.col("order_item_id"),
            F.col("order_id"),
            F.col("product_id"),
            F.col("quantity").cast("int").alias("quantity"),
            F.col("unit_price").cast("decimal(12,2)").alias("unit_price"),
            F.col("discount_amount").cast("decimal(12,2)").alias("discount_amount"),
        )
        .withColumn(
            "line_net_amount",
            (
                F.col("quantity").cast("decimal(18,2)")
                * F.col("unit_price").cast("decimal(18,2)")
                - F.col("discount_amount").cast("decimal(18,2)")
            ).cast("decimal(18,2)"),
        )
    )


def _order_item_amounts(deduplicated_order_items: DataFrame) -> DataFrame:
    return deduplicated_order_items.groupBy("order_id").agg(
        F.sum(
            F.col("quantity").cast("decimal(18,2)")
            * F.col("unit_price").cast("decimal(18,2)")
        )
        .cast("decimal(18,2)")
        .alias("order_gross_amount"),
        F.sum(F.col("discount_amount").cast("decimal(18,2)"))
        .cast("decimal(18,2)")
        .alias("order_discount_amount"),
        F.sum(F.col("line_net_amount").cast("decimal(18,2)"))
        .cast("decimal(18,2)")
        .alias("order_net_amount"),
        F.sum(F.col("quantity")).cast("int").alias("item_count"),
    )


def _date_key_from_timestamp(column_name: str) -> Column:
    return F.coalesce(
        F.date_format(F.to_date(F.col(column_name)), "yyyyMMdd").cast("int"),
        F.lit(UNKNOWN_SURROGATE_KEY).cast("int"),
    )


def _all_not_null(columns: list[str]) -> Column:
    condition = F.col(columns[0]).isNotNull()
    for column_name in columns[1:]:
        condition = condition & F.col(column_name).isNotNull()
    return condition


def _build_feature_tables(
    *,
    spark: SparkSession,
    catalog: str,
    gold_namespace: str,
    sources: list[SourceTable],
    as_of_ts: datetime,
) -> list[OutputMetric]:
    source_by_name = {source.table_name: source.df for source in sources}
    metrics = [
        _build_feat_customer_90d(
            spark=spark,
            catalog=catalog,
            gold_namespace=gold_namespace,
            target_table=_identifier(catalog, gold_namespace, "feat_customer_90d"),
            as_of_ts=as_of_ts,
        )
    ]
    if "stg_streaming_events" in source_by_name:
        metrics.append(
            _build_feat_stream_60m_snapshot(
                spark=spark,
                catalog=catalog,
                gold_namespace=gold_namespace,
                target_table=_identifier(catalog, gold_namespace, "feat_stream_60m"),
                streaming_events=source_by_name["stg_streaming_events"],
                as_of_ts=as_of_ts,
            )
        )
    else:
        metrics.append(
            OutputMetric(
                table_name="feat_stream_60m",
                identifier=_identifier(catalog, gold_namespace, "feat_stream_60m"),
                row_count=_row_count(
                    spark.read.table(_identifier(catalog, gold_namespace, "feat_stream_60m"))
                ),
            )
        )
    metrics.append(
        _build_feat_customer_unified(
            spark=spark,
            catalog=catalog,
            gold_namespace=gold_namespace,
            target_table=_identifier(catalog, gold_namespace, "feat_customer_unified"),
            as_of_ts=as_of_ts,
        )
    )
    return metrics


def _build_feat_customer_90d(
    *,
    spark: SparkSession,
    catalog: str,
    gold_namespace: str,
    target_table: str,
    as_of_ts: datetime,
) -> OutputMetric:
    columns = [
        "customer_id",
        "event_timestamp",
        "created_ts",
        "f_customer_total_orders_90d",
        "f_customer_avg_order_value_90d",
        "f_customer_distinct_categories_90d",
        "gold_processed_ts",
    ]
    current_customers = _current_gold_customers(spark, catalog, gold_namespace)
    fact_order = spark.read.table(_identifier(catalog, gold_namespace, "fact_order"))
    fact_order_item = spark.read.table(
        _identifier(catalog, gold_namespace, "fact_order_item")
    )
    dim_product = spark.read.table(_identifier(catalog, gold_namespace, "dim_product"))
    as_of_literal = F.lit(as_of_ts).cast("timestamp")
    window_start = as_of_ts - timedelta(days=90)

    orders_90d = fact_order.where(
        (F.col("order_timestamp") <= as_of_literal)
        & (F.col("order_timestamp") >= F.lit(window_start).cast("timestamp"))
    )
    order_agg = orders_90d.groupBy("customer_id").agg(
        F.countDistinct("order_id").cast("bigint").alias("f_customer_total_orders_90d"),
        F.coalesce(F.avg(F.col("order_net_amount").cast("decimal(18,2)")), F.lit(0))
        .cast("decimal(18,2)")
        .alias("f_customer_avg_order_value_90d"),
    )
    category_agg = (
        orders_90d.select("order_id", "customer_id")
        .join(fact_order_item.select("order_id", "product_key"), "order_id", "left")
        .join(
            dim_product.where(F.col("is_current")).select("product_key", "category"),
            "product_key",
            "left",
        )
        .groupBy("customer_id")
        .agg(
            F.countDistinct("category")
            .cast("bigint")
            .alias("f_customer_distinct_categories_90d")
        )
    )

    source_df = (
        current_customers.select("customer_id")
        .join(order_agg, "customer_id", "left")
        .join(category_agg, "customer_id", "left")
        .select(
            "customer_id",
            as_of_literal.alias("event_timestamp"),
            F.current_timestamp().alias("created_ts"),
            F.coalesce(F.col("f_customer_total_orders_90d"), F.lit(0))
            .cast("bigint")
            .alias("f_customer_total_orders_90d"),
            F.coalesce(F.col("f_customer_avg_order_value_90d"), F.lit(0))
            .cast("decimal(18,2)")
            .alias("f_customer_avg_order_value_90d"),
            F.coalesce(F.col("f_customer_distinct_categories_90d"), F.lit(0))
            .cast("bigint")
            .alias("f_customer_distinct_categories_90d"),
            F.current_timestamp().alias("gold_processed_ts"),
        )
    )
    return _merge_feature_and_count(
        spark=spark,
        target_table=target_table,
        source_df=source_df,
        merge_condition=(
            "target.customer_id = source.customer_id "
            "AND target.event_timestamp = source.event_timestamp"
        ),
        columns=columns,
        table_name="feat_customer_90d",
    )


def _build_feat_stream_60m_snapshot(
    *,
    spark: SparkSession,
    catalog: str,
    gold_namespace: str,
    target_table: str,
    streaming_events: DataFrame,
    as_of_ts: datetime,
) -> OutputMetric:
    columns = [
        "customer_id",
        "event_timestamp",
        "created_ts",
        "f_stream_views_30m",
        "f_stream_add_to_cart_30m",
        "f_stream_cart_to_purchase_ratio_60m",
        "gold_processed_ts",
    ]
    current_customers = _current_gold_customers(spark, catalog, gold_namespace)
    as_of_literal = F.lit(as_of_ts).cast("timestamp")
    start_30m = as_of_ts - timedelta(minutes=30)
    start_60m = as_of_ts - timedelta(minutes=60)

    events_60m = streaming_events.where(
        (F.col("event_timestamp") <= as_of_literal)
        & (F.col("event_timestamp") >= F.lit(start_60m).cast("timestamp"))
        & F.col("customer_id").isNotNull()
    )
    stream_agg = events_60m.groupBy("customer_id").agg(
        F.sum(
            F.when(
                (F.col("event_type") == "view")
                & (F.col("event_timestamp") >= F.lit(start_30m).cast("timestamp")),
                F.lit(1),
            ).otherwise(F.lit(0))
        )
        .cast("bigint")
        .alias("f_stream_views_30m"),
        F.sum(
            F.when(
                (F.col("event_type") == "add_to_cart")
                & (F.col("event_timestamp") >= F.lit(start_30m).cast("timestamp")),
                F.lit(1),
            ).otherwise(F.lit(0))
        )
        .cast("bigint")
        .alias("f_stream_add_to_cart_30m"),
        F.sum(F.when(F.col("event_type") == "add_to_cart", F.lit(1)).otherwise(F.lit(0)))
        .cast("bigint")
        .alias("_add_to_cart_60m"),
        F.sum(F.when(F.col("event_type") == "purchase", F.lit(1)).otherwise(F.lit(0)))
        .cast("bigint")
        .alias("_purchase_60m"),
    )
    source_df = (
        current_customers.select("customer_id")
        .join(stream_agg, "customer_id", "left")
        .select(
            "customer_id",
            as_of_literal.alias("event_timestamp"),
            F.current_timestamp().alias("created_ts"),
            F.coalesce(F.col("f_stream_views_30m"), F.lit(0))
            .cast("bigint")
            .alias("f_stream_views_30m"),
            F.coalesce(F.col("f_stream_add_to_cart_30m"), F.lit(0))
            .cast("bigint")
            .alias("f_stream_add_to_cart_30m"),
            F.when(F.coalesce(F.col("_add_to_cart_60m"), F.lit(0)) > 0, 
                F.coalesce(F.col("_purchase_60m"), F.lit(0)).cast("decimal(18,4)")
                / F.col("_add_to_cart_60m").cast("decimal(18,4)")
            )
            .otherwise(F.lit(0))
            .cast("decimal(18,4)")
            .alias("f_stream_cart_to_purchase_ratio_60m"),
            F.current_timestamp().alias("gold_processed_ts"),
        )
    )
    return _merge_feature_and_count(
        spark=spark,
        target_table=target_table,
        source_df=source_df,
        merge_condition=(
            "target.customer_id = source.customer_id "
            "AND target.event_timestamp = source.event_timestamp"
        ),
        columns=columns,
        table_name="feat_stream_60m",
    )


def _build_feat_customer_unified(
    *,
    spark: SparkSession,
    catalog: str,
    gold_namespace: str,
    target_table: str,
    as_of_ts: datetime,
) -> OutputMetric:
    columns = [
        "customer_id",
        "event_timestamp",
        "created_ts",
        "f_customer_total_orders_90d",
        "f_customer_avg_order_value_90d",
        "f_customer_distinct_categories_90d",
        "f_stream_views_30m",
        "f_stream_add_to_cart_30m",
        "f_stream_cart_to_purchase_ratio_60m",
        "gold_processed_ts",
    ]
    current_customers = _current_gold_customers(spark, catalog, gold_namespace)
    offline = _latest_feature_rows(
        spark.read.table(_identifier(catalog, gold_namespace, "feat_customer_90d")),
        as_of_ts=as_of_ts,
    )
    stream = _latest_feature_rows(
        spark.read.table(_identifier(catalog, gold_namespace, "feat_stream_60m")),
        as_of_ts=as_of_ts,
    )
    as_of_literal = F.lit(as_of_ts).cast("timestamp")
    source_df = (
        current_customers.select("customer_id")
        .join(offline.alias("offline"), "customer_id", "left")
        .join(stream.alias("stream"), "customer_id", "left")
        .select(
            "customer_id",
            as_of_literal.alias("event_timestamp"),
            F.current_timestamp().alias("created_ts"),
            F.coalesce(F.col("offline.f_customer_total_orders_90d"), F.lit(0))
            .cast("bigint")
            .alias("f_customer_total_orders_90d"),
            F.coalesce(F.col("offline.f_customer_avg_order_value_90d"), F.lit(0))
            .cast("decimal(18,2)")
            .alias("f_customer_avg_order_value_90d"),
            F.coalesce(F.col("offline.f_customer_distinct_categories_90d"), F.lit(0))
            .cast("bigint")
            .alias("f_customer_distinct_categories_90d"),
            F.coalesce(F.col("stream.f_stream_views_30m"), F.lit(0))
            .cast("bigint")
            .alias("f_stream_views_30m"),
            F.coalesce(F.col("stream.f_stream_add_to_cart_30m"), F.lit(0))
            .cast("bigint")
            .alias("f_stream_add_to_cart_30m"),
            F.coalesce(F.col("stream.f_stream_cart_to_purchase_ratio_60m"), F.lit(0))
            .cast("decimal(18,4)")
            .alias("f_stream_cart_to_purchase_ratio_60m"),
            F.current_timestamp().alias("gold_processed_ts"),
        )
    )
    return _merge_feature_and_count(
        spark=spark,
        target_table=target_table,
        source_df=source_df,
        merge_condition=(
            "target.customer_id = source.customer_id "
            "AND target.event_timestamp = source.event_timestamp"
        ),
        columns=columns,
        table_name="feat_customer_unified",
    )


def _latest_feature_rows(df: DataFrame, *, as_of_ts: datetime) -> DataFrame:
    window = Window.partitionBy("customer_id").orderBy(
        F.col("event_timestamp").desc_nulls_last(),
        F.col("created_ts").desc_nulls_last(),
    )
    return (
        df.where(F.col("event_timestamp") <= F.lit(as_of_ts).cast("timestamp"))
        .withColumn("_feature_row_number", F.row_number().over(window))
        .where(F.col("_feature_row_number") == 1)
        .drop("_feature_row_number")
    )


def _current_gold_customers(
    spark: SparkSession,
    catalog: str,
    gold_namespace: str,
) -> DataFrame:
    return spark.read.table(_identifier(catalog, gold_namespace, "dim_customer")).where(
        (F.col("is_current")) & (F.col("customer_key") != UNKNOWN_SURROGATE_KEY)
    )


def _dim_customer_schema() -> StructType:
    return StructType(
        [
            StructField("customer_key", LongType(), False),
            StructField("customer_id", StringType(), False),
            StructField("signup_ts", TimestampType(), True),
            StructField("country", StringType(), True),
            StructField("segment", StringType(), True),
            StructField("marketing_opt_in", BooleanType(), True),
            StructField("valid_from_ts", TimestampType(), True),
            StructField("valid_to_ts", TimestampType(), True),
            StructField("is_current", BooleanType(), False),
            StructField("gold_processed_ts", TimestampType(), False),
        ]
    )


def _dim_product_schema() -> StructType:
    return StructType(
        [
            StructField("product_key", LongType(), False),
            StructField("product_id", StringType(), False),
            StructField("category", StringType(), True),
            StructField("brand", StringType(), True),
            StructField("base_price", DecimalType(12, 2), True),
            StructField("is_active", BooleanType(), True),
            StructField("created_ts", TimestampType(), True),
            StructField("valid_from_ts", TimestampType(), True),
            StructField("valid_to_ts", TimestampType(), True),
            StructField("is_current", BooleanType(), False),
            StructField("gold_processed_ts", TimestampType(), False),
        ]
    )


def _dim_date_schema() -> StructType:
    return StructType(
        [
            StructField("date_key", IntegerType(), False),
            StructField("calendar_date", DateType(), True),
            StructField("day_of_week", IntegerType(), True),
            StructField("month", IntegerType(), True),
            StructField("year", IntegerType(), True),
            StructField("is_weekend", BooleanType(), True),
            StructField("gold_processed_ts", TimestampType(), False),
        ]
    )


def _dim_payment_method_schema() -> StructType:
    return StructType(
        [
            StructField("payment_method_key", LongType(), False),
            StructField("payment_method", StringType(), False),
            StructField("gold_processed_ts", TimestampType(), False),
        ]
    )


def _dim_order_status_schema() -> StructType:
    return StructType(
        [
            StructField("order_status_key", LongType(), False),
            StructField("order_status", StringType(), False),
            StructField("gold_processed_ts", TimestampType(), False),
        ]
    )


def deterministic_surrogate_key(*columns: str) -> Column:
    """Return a deterministic positive BIGINT key; 0 is reserved for unknown rows."""
    if not columns:
        raise ValueError("At least one source column is required for a surrogate key.")

    normalized_columns = [
        F.coalesce(F.col(column_name).cast("string"), F.lit("__NULL__"))
        for column_name in columns
    ]
    return (
        F.pmod(F.xxhash64(*normalized_columns), F.lit(9223372036854775806))
        + F.lit(1)
    ).cast("bigint")


def merge_into_iceberg_table(
    *,
    spark: SparkSession,
    source_df: DataFrame,
    target_table: str,
    merge_condition: str,
    columns: list[str],
    temp_view: str = "_gold_merge_source",
) -> None:
    """Idempotently upsert a DataFrame into an Iceberg table using MERGE INTO."""
    if not columns:
        raise ValueError("At least one column is required for MERGE.")

    source_df.createOrReplaceTempView(temp_view)
    update_clause = ", ".join(f"target.{column} = source.{column}" for column in columns)
    insert_columns = ", ".join(columns)
    insert_values = ", ".join(f"source.{column}" for column in columns)

    spark.sql(
        f"""
        MERGE INTO {target_table} AS target
        USING {temp_view} AS source
        ON {merge_condition}
        WHEN MATCHED THEN UPDATE SET {update_clause}
        WHEN NOT MATCHED THEN INSERT ({insert_columns}) VALUES ({insert_values})
        """
    )


def _append_run_metadata(
    *,
    spark: SparkSession,
    target_table: str,
    run_id: str,
    profile: str,
    catalog: str,
    silver_namespace: str,
    gold_namespace: str,
    backfill_days: int,
    as_of_ts: datetime | None,
    started_ts: datetime,
    ended_ts: datetime,
    status: str,
    input_tables: int,
    input_rows: int,
    output_tables: int,
    output_rows: int,
    error_summary: str | None,
) -> None:
    schema = StructType(
        [
            StructField("run_id", StringType(), False),
            StructField("pipeline_name", StringType(), False),
            StructField("profile", StringType(), False),
            StructField("catalog_name", StringType(), False),
            StructField("silver_namespace", StringType(), False),
            StructField("gold_namespace", StringType(), False),
            StructField("backfill_days", IntegerType(), False),
            StructField("as_of_ts", TimestampType(), True),
            StructField("started_ts", TimestampType(), False),
            StructField("ended_ts", TimestampType(), False),
            StructField("status", StringType(), False),
            StructField("input_tables", IntegerType(), False),
            StructField("input_rows", LongType(), False),
            StructField("output_tables", IntegerType(), False),
            StructField("output_rows", LongType(), False),
            StructField("error_summary", StringType(), True),
        ]
    )
    row = [
        (
            run_id,
            PIPELINE_NAME,
            profile,
            catalog,
            silver_namespace,
            gold_namespace,
            backfill_days,
            as_of_ts,
            started_ts,
            ended_ts,
            status,
            input_tables,
            input_rows,
            output_tables,
            output_rows,
            error_summary,
        )
    ]
    spark.createDataFrame(row, schema=schema).writeTo(target_table).append()


def _append_quality_results(
    *,
    spark: SparkSession,
    target_table: str,
    rows: list[tuple[str, str, str, str, str, str, str, datetime]],
) -> None:
    if not rows:
        return
    schema = StructType(
        [
            StructField("run_id", StringType(), False),
            StructField("check_name", StringType(), False),
            StructField("table_name", StringType(), False),
            StructField("check_status", StringType(), False),
            StructField("observed_value", StringType(), True),
            StructField("threshold_value", StringType(), True),
            StructField("details", StringType(), True),
            StructField("checked_ts", TimestampType(), False),
        ]
    )
    spark.createDataFrame(rows, schema=schema).writeTo(target_table).append()


def _row_count(df: DataFrame) -> int:
    return int(df.count())


def _duplicate_row_count(df: DataFrame, keys: list[str]) -> int:
    row = (
        df.where(_all_not_null(keys))
        .groupBy(*keys)
        .count()
        .where(F.col("count") > 1)
        .select(F.coalesce(F.sum(F.col("count") - F.lit(1)), F.lit(0)).alias("duplicates"))
        .first()
    )
    return int(row["duplicates"]) if row is not None else 0


def _max_order_total_delta(
    *,
    fact_order: DataFrame,
    fact_order_item: DataFrame,
) -> float:
    item_totals = fact_order_item.groupBy("order_id").agg(
        F.sum(F.col("line_net_amount").cast("decimal(18,2)")).alias("item_net_amount")
    )
    row = (
        fact_order.select("order_id", "order_net_amount")
        .join(item_totals, "order_id", "left")
        .select(
            F.coalesce(
                F.max(
                    F.abs(
                        F.col("order_net_amount").cast("double")
                        - F.coalesce(F.col("item_net_amount").cast("double"), F.lit(0.0))
                    )
                ),
                F.lit(0.0),
            ).alias("max_delta")
        )
        .first()
    )
    return float(row["max_delta"]) if row is not None else 0.0


def _parse_optional_timestamp(raw_value: str | None) -> datetime | None:
    if raw_value is None:
        return None
    normalized = raw_value.replace("Z", "+00:00")
    return datetime.fromisoformat(normalized)


def _new_run_id(profile: str) -> str:
    generated_at = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    return f"gold_{profile}_{generated_at}_{uuid4().hex[:8]}"


def _identifier(catalog: str, namespace: str, table_name: str) -> str:
    return f"{catalog}.{namespace}.{table_name}"


if __name__ == "__main__":
    main()
