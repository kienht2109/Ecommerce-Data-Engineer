"""Shared Iceberg REST catalog setup for local PyFlink jobs."""

from __future__ import annotations

import os

from pyflink.table import TableEnvironment


CATALOG_NAME = os.getenv("ICEBERG_CATALOG_NAME", "lakehouse")
ICEBERG_REST_URI = os.getenv("ICEBERG_REST_URI", "http://iceberg-rest:8181")
ICEBERG_WAREHOUSE = os.getenv("ICEBERG_WAREHOUSE", "s3://iceberg/warehouse")
S3_ENDPOINT = os.getenv("S3_ENDPOINT", "http://minio:9000")
AWS_ACCESS_KEY_ID = os.getenv("AWS_ACCESS_KEY_ID", "minioadmin")
AWS_SECRET_ACCESS_KEY = os.getenv("AWS_SECRET_ACCESS_KEY", "minioadmin")
AWS_REGION = os.getenv("AWS_REGION", "us-east-1")


def create_lakehouse_catalog(table_env: TableEnvironment) -> str:
    table_env.execute_sql(
        f"""
        CREATE CATALOG {CATALOG_NAME} WITH (
            'type' = 'iceberg',
            'catalog-type' = 'rest',
            'uri' = '{ICEBERG_REST_URI}',
            'warehouse' = '{ICEBERG_WAREHOUSE}',
            'io-impl' = 'org.apache.iceberg.aws.s3.S3FileIO',
            's3.endpoint' = '{S3_ENDPOINT}',
            's3.path-style-access' = 'true',
            's3.access-key-id' = '{AWS_ACCESS_KEY_ID}',
            's3.secret-access-key' = '{AWS_SECRET_ACCESS_KEY}',
            'client.region' = '{AWS_REGION}'
        )
        """
    )
    return CATALOG_NAME
