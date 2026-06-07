from __future__ import annotations

import argparse
import os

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


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Inspect offline Bronze Iceberg tables written by the generator."
    )
    parser.add_argument("table", help="Bronze table name, for example raw_orders.")
    parser.add_argument(
        "sample_size",
        nargs="?",
        type=int,
        default=5,
        help="Number of sample rows to print.",
    )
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

    if args.sample_size <= 0:
        raise ValueError("sample_size must be greater than zero")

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

    identifier = controller.identifier(args.namespace, args.table)
    if not controller.catalog.table_exists(identifier):
        available_tables = ", ".join(
            ".".join(table_identifier)
            for table_identifier in controller.catalog.list_tables(args.namespace)
        )
        raise ValueError(
            f"Table not found: {identifier}. Available tables: {available_tables or '(none)'}"
        )

    table = controller.catalog.load_table(identifier)
    arrow_table = table.scan().to_arrow()
    sample = arrow_table.slice(0, args.sample_size)

    print(f"Table: {identifier}")
    print(f"Location: {table.location()}")
    print(f"Rows: {arrow_table.num_rows}")
    print("Columns:")
    for field in arrow_table.schema:
        print(f"  - {field.name}: {field.type}")

    print(f"Sample rows ({min(args.sample_size, arrow_table.num_rows)}):")
    for row in sample.to_pylist():
        print(row)


if __name__ == "__main__":
    main()
