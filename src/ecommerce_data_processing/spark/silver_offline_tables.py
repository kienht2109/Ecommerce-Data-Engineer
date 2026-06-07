"""Build offline Silver staging Iceberg tables from offline Bronze tables."""

from __future__ import annotations

import argparse

from pyspark.sql import Column, DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.window import Window


BRONZE_NAMESPACE = "bronze"
SILVER_NAMESPACE = "silver"


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Clean offline Bronze Iceberg tables into Silver staging tables."
    )
    parser.add_argument("--profile", default="dev", help="Source profile label for logs.")
    parser.add_argument("--catalog", default="lakehouse", help="Spark Iceberg catalog name.")
    parser.add_argument(
        "--bronze-namespace",
        default=BRONZE_NAMESPACE,
        help="Namespace containing raw offline Bronze tables.",
    )
    parser.add_argument(
        "--silver-namespace",
        default=SILVER_NAMESPACE,
        help="Namespace for Silver staging tables.",
    )
    args = parser.parse_args()

    spark = (
        SparkSession.builder.appName(f"silver-offline-tables-{args.profile}")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    try:
        spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {args.catalog}.{args.bronze_namespace}")
        spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {args.catalog}.{args.silver_namespace}")

        bronze = lambda table_name: _read_table(
            spark,
            args.catalog,
            args.bronze_namespace,
            table_name,
        )
        silver = lambda table_name: _identifier(
            args.catalog,
            args.silver_namespace,
            table_name,
        )

        raw_customers = bronze("raw_customers")
        raw_products = bronze("raw_products")
        raw_orders = bronze("raw_orders")
        raw_order_items = bronze("raw_order_items")
        raw_payments = bronze("raw_payments")

        jobs: list[tuple[str, DataFrame, str, list[str] | None, DataFrame | None]] = [
            (
                "customers",
                _clean_customers(raw_customers),
                silver("stg_customers"),
                None,
                None,
            ),
            (
                "products",
                _clean_products(raw_products),
                silver("stg_products"),
                None,
                None,
            ),
            (
                "orders",
                _clean_orders(raw_orders),
                silver("stg_orders"),
                None,
                None,
            ),
            (
                "order_items",
                _clean_order_items(raw_order_items),
                silver("stg_order_items"),
                ["order_id", "product_id", "quantity", "unit_price"],
                raw_order_items,
            ),
            (
                "payments",
                _clean_payments(raw_payments),
                silver("stg_payments"),
                None,
                None,
            ),
        ]

        print(f"Running offline Silver job for profile={args.profile}")
        for label, silver_df, target_table, duplicate_business_key, raw_df in jobs:
            _write_silver_table(
                label=label,
                df=silver_df,
                target_table=target_table,
                duplicate_business_key=duplicate_business_key,
                duplicate_source_df=raw_df,
            )
    finally:
        spark.stop()


def _read_table(
    spark: SparkSession,
    catalog: str,
    namespace: str,
    table_name: str,
) -> DataFrame:
    identifier = _identifier(catalog, namespace, table_name)
    try:
        return spark.read.table(identifier)
    except Exception as exc:
        raise RuntimeError(
            f"Could not read {identifier}. Run `just bronze-offline dev` first."
        ) from exc


def _clean_customers(df: DataFrame) -> DataFrame:
    cleaned = df.select(
        _clean_string("customer_id", "upper").alias("customer_id"),
        F.col("signup_ts").cast("timestamp").alias("signup_ts"),
        _clean_string("country", "upper").alias("country"),
        _clean_string("segment", "lower").alias("segment"),
        F.col("marketing_opt_in").cast("boolean").alias("marketing_opt_in"),
        *_metadata_columns(),
    )
    return _deduplicate(cleaned, ["customer_id"])


def _clean_products(df: DataFrame) -> DataFrame:
    cleaned = df.select(
        _clean_string("product_id", "upper").alias("product_id"),
        _clean_string("category", "lower").alias("category"),
        _clean_string("brand").alias("brand"),
        F.col("base_price").cast("decimal(12,2)").alias("base_price"),
        F.col("is_active").cast("boolean").alias("is_active"),
        F.col("created_ts").cast("timestamp").alias("created_ts"),
        *_metadata_columns(),
    )
    return _deduplicate(cleaned, ["product_id"])


def _clean_orders(df: DataFrame) -> DataFrame:
    with_optional = _ensure_nullable_columns(
        df,
        {
            "shipping_method": "string",
            "coupon_code": "string",
        },
    )
    cleaned = with_optional.select(
        _clean_string("order_id", "upper").alias("order_id"),
        _clean_string("customer_id", "upper").alias("customer_id"),
        F.col("order_timestamp").cast("timestamp").alias("order_timestamp"),
        F.to_date(F.col("order_date").cast("string")).alias("order_date"),
        _clean_string("status", "lower").alias("status"),
        _clean_string("shipping_city").alias("shipping_city"),
        _clean_string("shipping_method", "lower").alias("shipping_method"),
        _clean_string("coupon_code", "upper").alias("coupon_code"),
        *_metadata_columns(),
    )
    return _deduplicate(cleaned, ["order_id"])


def _clean_order_items(df: DataFrame) -> DataFrame:
    cleaned = df.select(
        _clean_string("order_item_id", "upper").alias("order_item_id"),
        _clean_string("order_id", "upper").alias("order_id"),
        _clean_string("product_id", "upper").alias("product_id"),
        F.col("quantity").cast("int").alias("quantity"),
        F.col("unit_price").cast("decimal(12,2)").alias("unit_price"),
        F.col("discount_amount").cast("decimal(12,2)").alias("discount_amount"),
        *_metadata_columns(),
    )
    return _deduplicate(cleaned, ["order_item_id"])


def _clean_payments(df: DataFrame) -> DataFrame:
    cleaned = df.select(
        _clean_string("payment_id", "upper").alias("payment_id"),
        _clean_string("order_id", "upper").alias("order_id"),
        F.col("payment_timestamp").cast("timestamp").alias("payment_timestamp"),
        F.to_date(F.col("payment_date").cast("string")).alias("payment_date"),
        _clean_string("payment_method", "lower").alias("payment_method"),
        F.col("amount").cast("decimal(12,2)").alias("amount"),
        _clean_string("payment_status", "lower").alias("payment_status"),
        *_metadata_columns(),
    )
    return _deduplicate(cleaned, ["payment_id"])


def _write_silver_table(
    *,
    label: str,
    df: DataFrame,
    target_table: str,
    duplicate_business_key: list[str] | None,
    duplicate_source_df: DataFrame | None,
) -> None:
    input_count = df.count()
    business_duplicates_before = (
        _duplicate_row_count(
            duplicate_source_df if duplicate_source_df is not None else df,
            duplicate_business_key,
        )
        if duplicate_business_key is not None
        else None
    )

    df.writeTo(target_table).using("iceberg").createOrReplace()
    output_df = df.sparkSession.read.table(target_table)
    output_count = output_df.count()

    print(f"{label}: {input_count} cleaned rows -> {output_count} rows in {target_table}")
    if duplicate_business_key is not None:
        business_duplicates_after = _duplicate_row_count(
            output_df,
            duplicate_business_key,
        )
        print(
            f"{label}: duplicate business-key rows "
            f"before={business_duplicates_before}, after={business_duplicates_after}"
        )


def _deduplicate(df: DataFrame, keys: list[str]) -> DataFrame:
    filtered = df.where(_all_not_null(keys))
    window = Window.partitionBy(*keys).orderBy(
        F.col("ingest_ts").desc_nulls_last(),
        F.col("batch_id").desc_nulls_last(),
    )
    return (
        filtered.withColumn("_silver_row_number", F.row_number().over(window))
        .where(F.col("_silver_row_number") == 1)
        .drop("_silver_row_number")
        .withColumn("silver_processed_ts", F.current_timestamp())
    )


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


def _metadata_columns() -> list[Column]:
    return [
        _clean_string("source_profile").alias("source_profile"),
        _clean_string("batch_id").alias("batch_id"),
        F.col("ingest_ts").cast("timestamp").alias("ingest_ts"),
    ]


def _clean_string(column_name: str, case: str | None = None) -> Column:
    cleaned = F.trim(F.col(column_name).cast("string"))
    cleaned = F.when(cleaned == "", None).otherwise(cleaned)
    if case == "upper":
        return F.upper(cleaned)
    if case == "lower":
        return F.lower(cleaned)
    return cleaned


def _ensure_nullable_columns(df: DataFrame, columns: dict[str, str]) -> DataFrame:
    for column_name, data_type in columns.items():
        if column_name not in df.columns:
            df = df.withColumn(column_name, F.lit(None).cast(data_type))
    return df


def _all_not_null(columns: list[str]) -> Column:
    condition = F.col(columns[0]).isNotNull()
    for column_name in columns[1:]:
        condition = condition & F.col(column_name).isNotNull()
    return condition


def _identifier(catalog: str, namespace: str, table_name: str) -> str:
    return f"{catalog}.{namespace}.{table_name}"


if __name__ == "__main__":
    main()
