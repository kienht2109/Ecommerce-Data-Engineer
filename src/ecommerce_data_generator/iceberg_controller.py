from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path

import pyarrow as pa
from pyiceberg.catalog import Catalog, load_catalog
from pyiceberg.table import Table


DEFAULT_CATALOG_NAME = "lakehouse"
DEFAULT_CATALOG_URI = "http://localhost:8181"
DEFAULT_WAREHOUSE = "s3://iceberg/warehouse"
DEFAULT_S3_ENDPOINT = "http://localhost:9000"
DEFAULT_S3_ACCESS_KEY_ID = "minioadmin"
DEFAULT_S3_SECRET_ACCESS_KEY = "minioadmin"
DEFAULT_S3_REGION = "us-east-1"


@dataclass(frozen=True)
class IcebergControllerConfig:
    catalog_name: str = DEFAULT_CATALOG_NAME
    catalog_uri: str = DEFAULT_CATALOG_URI
    warehouse: str = DEFAULT_WAREHOUSE
    s3_endpoint: str = DEFAULT_S3_ENDPOINT
    s3_access_key_id: str = DEFAULT_S3_ACCESS_KEY_ID
    s3_secret_access_key: str = DEFAULT_S3_SECRET_ACCESS_KEY
    s3_region: str = DEFAULT_S3_REGION


class IcebergController:
    """Small learning-focused wrapper around PyIceberg catalog writes."""

    def __init__(self, config: IcebergControllerConfig) -> None:
        self.config = config
        _ensure_sqlite_parent(config.catalog_uri)
        self.catalog = _load_catalog(config)

    def create_namespace_if_needed(self, namespace: str) -> None:
        self.catalog.create_namespace_if_not_exists(namespace)

    def create_or_load_table(
        self,
        *,
        namespace: str,
        table_name: str,
        schema: pa.Schema,
    ) -> Table:
        identifier = self.identifier(namespace, table_name)
        return self.catalog.create_table_if_not_exists(identifier, schema=schema)

    def append_arrow_table(
        self,
        *,
        namespace: str,
        table_name: str,
        arrow_table: pa.Table,
    ) -> Table:
        table = self.create_or_load_table(
            namespace=namespace,
            table_name=table_name,
            schema=arrow_table.schema,
        )
        table.append(arrow_table)
        return self.catalog.load_table(self.identifier(namespace, table_name))

    @staticmethod
    def identifier(namespace: str, table_name: str) -> str:
        return f"{namespace}.{table_name}"


def _load_catalog(config: IcebergControllerConfig) -> Catalog:
    catalog_properties = {
        "type": _catalog_type_from_uri(config.catalog_uri),
        "uri": config.catalog_uri,
        "warehouse": config.warehouse,
        "py-io-impl": "pyiceberg.io.pyarrow.PyArrowFileIO",
    }
    if config.warehouse.startswith(("s3://", "s3a://", "s3n://")):
        catalog_properties.update(
            {
                "s3.endpoint": config.s3_endpoint,
                "s3.access-key-id": config.s3_access_key_id,
                "s3.secret-access-key": config.s3_secret_access_key,
                "s3.region": config.s3_region,
                "s3.force-virtual-addressing": "false",
            }
        )

    return load_catalog(config.catalog_name, **catalog_properties)


def _catalog_type_from_uri(catalog_uri: str) -> str:
    if catalog_uri.startswith("sqlite:///"):
        return "sql"
    return "rest"


def _ensure_sqlite_parent(catalog_uri: str) -> None:
    if not catalog_uri.startswith("sqlite:///"):
        return

    raw_path = catalog_uri.removeprefix("sqlite:///")
    if not raw_path or raw_path == ":memory:":
        return

    db_path = Path(raw_path)
    if not db_path.is_absolute():
        db_path = Path.cwd() / db_path
    db_path.parent.mkdir(parents=True, exist_ok=True)
