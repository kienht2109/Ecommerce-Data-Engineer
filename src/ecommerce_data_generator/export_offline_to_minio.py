from __future__ import annotations

import argparse
import os
from datetime import UTC, datetime
from typing import Any

import pyarrow as pa

from .config import load_config
from .iceberg_controller import (
    DEFAULT_CATALOG_NAME,
    DEFAULT_CATALOG_URI,
    DEFAULT_S3_ACCESS_KEY_ID,
    DEFAULT_S3_ENDPOINT,
    DEFAULT_S3_REGION,
    DEFAULT_S3_SECRET_ACCESS_KEY,
    DEFAULT_WAREHOUSE,
    IcebergController,
    IcebergControllerConfig,
)
from .reference_tables import generate_customers, generate_products
from .transaction_tables import (
    generate_order_items,
    generate_orders,
    generate_payments,
)


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Generate offline ecommerce source tables and append raw Bronze Iceberg tables."
    )
    parser.add_argument("--profile", default="dev", help="Generator profile to load.")
    parser.add_argument(
        "--catalog-name",
        default=os.getenv("ICEBERG_CATALOG_NAME", DEFAULT_CATALOG_NAME),
        help="PyIceberg catalog name.",
    )
    parser.add_argument(
        "--catalog-uri",
        default=os.getenv("ICEBERG_CATALOG_URI", DEFAULT_CATALOG_URI),
        help="PyIceberg catalog URI. Defaults to the local Iceberg REST catalog.",
    )
    parser.add_argument(
        "--warehouse",
        default=os.getenv("ICEBERG_WAREHOUSE", DEFAULT_WAREHOUSE),
        help="Iceberg warehouse location, for example s3://iceberg/warehouse.",
    )
    parser.add_argument(
        "--namespace",
        default=os.getenv("BRONZE_NAMESPACE", "bronze"),
        help="Iceberg namespace for offline Bronze tables.",
    )
    parser.add_argument(
        "--batch-id",
        default=None,
        help="Optional batch id written as Bronze metadata. Defaults to a UTC timestamp-based id.",
    )
    parser.add_argument(
        "--s3-endpoint",
        default=os.getenv("S3_ENDPOINT", DEFAULT_S3_ENDPOINT),
        help="S3-compatible endpoint used when --warehouse starts with s3://.",
    )
    parser.add_argument(
        "--s3-access-key-id",
        default=os.getenv("AWS_ACCESS_KEY_ID", DEFAULT_S3_ACCESS_KEY_ID),
        help="S3 access key used when --warehouse starts with s3://.",
    )
    parser.add_argument(
        "--s3-secret-access-key",
        default=os.getenv("AWS_SECRET_ACCESS_KEY", DEFAULT_S3_SECRET_ACCESS_KEY),
        help="S3 secret key used when --warehouse starts with s3://.",
    )
    parser.add_argument(
        "--s3-region",
        default=os.getenv("AWS_REGION", DEFAULT_S3_REGION),
        help="S3 region used when --warehouse starts with s3://.",
    )
    args = parser.parse_args()

    batch_id = args.batch_id or _new_batch_id(args.profile)
    ingest_ts = datetime.now(UTC)
    config = load_config(args.profile)

    customers = generate_customers(config)
    products = generate_products(config)
    orders = generate_orders(config, customers)
    order_items = generate_order_items(config, orders, products)
    payments = generate_payments(config, orders, order_items)

    tables = {
        "raw_customers": (customers, _customer_schema()),
        "raw_products": (products, _product_schema()),
        "raw_orders": (orders, _order_schema()),
        "raw_order_items": (order_items, _order_item_schema()),
        "raw_payments": (payments, _payment_schema()),
    }

    controller = IcebergController(
        IcebergControllerConfig(
            catalog_name=args.catalog_name,
            catalog_uri=args.catalog_uri,
            warehouse=args.warehouse,
            s3_endpoint=args.s3_endpoint,
            s3_access_key_id=args.s3_access_key_id,
            s3_secret_access_key=args.s3_secret_access_key,
            s3_region=args.s3_region,
        )
    )
    controller.create_namespace_if_needed(args.namespace)

    print(f"Writing offline Bronze batch: {batch_id}")
    print(f"Catalog: {args.catalog_name} ({args.catalog_uri})")
    print(f"Warehouse: {args.warehouse}")
    print(f"Namespace: {args.namespace}")

    for table_name, (rows, schema) in tables.items():
        arrow_table = _build_arrow_table(
            rows=rows,
            schema=schema,
            source_profile=args.profile,
            batch_id=batch_id,
            ingest_ts=ingest_ts,
        )
        iceberg_table = controller.append_arrow_table(
            namespace=args.namespace,
            table_name=table_name,
            arrow_table=arrow_table,
        )
        print(f"{table_name}: {len(rows)} rows -> {iceberg_table.location()}")


def _new_batch_id(profile: str) -> str:
    generated_at = datetime.now(UTC).strftime("%Y%m%dT%H%M%SZ")
    return f"{profile}_{generated_at}"


def _build_arrow_table(
    *,
    rows: list[dict[str, Any]],
    schema: pa.Schema,
    source_profile: str,
    batch_id: str,
    ingest_ts: datetime,
) -> pa.Table:
    bronze_rows = [
        {
            **row,
            "source_profile": source_profile,
            "batch_id": batch_id,
            "ingest_ts": ingest_ts,
        }
        for row in rows
    ]
    return pa.Table.from_pylist(bronze_rows, schema=schema)


def _metadata_fields() -> list[pa.Field]:
    return [
        pa.field("source_profile", pa.string(), nullable=False),
        pa.field("batch_id", pa.string(), nullable=False),
        pa.field("ingest_ts", pa.timestamp("us", tz="UTC"), nullable=False),
    ]


def _customer_schema() -> pa.Schema:
    return pa.schema(
        [
            pa.field("customer_id", pa.string(), nullable=False),
            pa.field("signup_ts", pa.timestamp("us"), nullable=False),
            pa.field("country", pa.string(), nullable=False),
            pa.field("segment", pa.string(), nullable=False),
            pa.field("marketing_opt_in", pa.bool_(), nullable=False),
            *_metadata_fields(),
        ]
    )


def _product_schema() -> pa.Schema:
    return pa.schema(
        [
            pa.field("product_id", pa.string(), nullable=False),
            pa.field("category", pa.string(), nullable=False),
            pa.field("brand", pa.string(), nullable=False),
            pa.field("base_price", pa.float64(), nullable=False),
            pa.field("is_active", pa.bool_(), nullable=False),
            pa.field("created_ts", pa.timestamp("us"), nullable=False),
            *_metadata_fields(),
        ]
    )


def _order_schema() -> pa.Schema:
    return pa.schema(
        [
            pa.field("order_id", pa.string(), nullable=False),
            pa.field("customer_id", pa.string(), nullable=False),
            pa.field("order_timestamp", pa.timestamp("us"), nullable=False),
            pa.field("order_date", pa.string(), nullable=False),
            pa.field("status", pa.string(), nullable=False),
            pa.field("shipping_city", pa.string(), nullable=False),
            pa.field("shipping_method", pa.string()),
            pa.field("coupon_code", pa.string()),
            *_metadata_fields(),
        ]
    )


def _order_item_schema() -> pa.Schema:
    return pa.schema(
        [
            pa.field("order_item_id", pa.string(), nullable=False),
            pa.field("order_id", pa.string(), nullable=False),
            pa.field("product_id", pa.string(), nullable=False),
            pa.field("quantity", pa.int64(), nullable=False),
            pa.field("unit_price", pa.float64(), nullable=False),
            pa.field("discount_amount", pa.float64(), nullable=False),
            *_metadata_fields(),
        ]
    )


def _payment_schema() -> pa.Schema:
    return pa.schema(
        [
            pa.field("payment_id", pa.string(), nullable=False),
            pa.field("order_id", pa.string(), nullable=False),
            pa.field("payment_timestamp", pa.timestamp("us"), nullable=False),
            pa.field("payment_date", pa.string(), nullable=False),
            pa.field("payment_method", pa.string(), nullable=False),
            pa.field("amount", pa.float64(), nullable=False),
            pa.field("payment_status", pa.string(), nullable=False),
            *_metadata_fields(),
        ]
    )


if __name__ == "__main__":
    main()
