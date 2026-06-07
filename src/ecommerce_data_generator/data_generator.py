from __future__ import annotations

import argparse
import os
import time
from collections.abc import Iterable
from dataclasses import dataclass
from typing import Any

import psycopg2
from psycopg2 import sql
from psycopg2.extensions import connection as PgConnection
from psycopg2.extras import execute_values

from .config import GeneratorConfig, load_config
from .reference_tables import generate_customers, generate_products
from .streaming_events import iter_streaming_events
from .transaction_tables import generate_orders


EVENT_COLUMNS = (
    "event_id",
    "event_type",
    "event_timestamp",
    "created_ts",
    "customer_id",
    "session_id",
    "device_type",
    "source",
    "product_id",
    "order_id",
    "quantity",
    "price",
)


@dataclass(frozen=True)
class PostgresSettings:
    host: str = "localhost"
    port: int = 5432
    database: str = "ecommerce_db"
    user: str = "postgres"
    password: str = "postgres"
    schema: str = "public"
    table: str = "streaming_events"

    @classmethod
    def from_env(cls) -> "PostgresSettings":
        schema, table = _parse_table_name(
            os.getenv("POSTGRES_STREAMING_EVENTS_TABLE", "public.streaming_events")
        )
        return cls(
            host=os.getenv("POSTGRES_HOST", "localhost"),
            port=int(os.getenv("POSTGRES_PORT", "5432")),
            database=os.getenv("POSTGRES_DB", "ecommerce_db"),
            user=os.getenv("POSTGRES_USER", "postgres"),
            password=os.getenv("POSTGRES_PASSWORD", "postgres"),
            schema=schema,
            table=table,
        )


def connect_to_postgres(
    settings: PostgresSettings,
    *,
    retries: int = 10,
    retry_delay_seconds: float = 2.0,
) -> PgConnection:
    for attempt in range(1, retries + 1):
        try:
            return psycopg2.connect(
                host=settings.host,
                port=settings.port,
                dbname=settings.database,
                user=settings.user,
                password=settings.password,
            )
        except psycopg2.OperationalError:
            if attempt == retries:
                raise
            time.sleep(retry_delay_seconds)

    raise RuntimeError("Unable to connect to PostgreSQL")


def ensure_streaming_events_table(
    conn: PgConnection,
    *,
    schema: str,
    table: str,
) -> None:
    table_ref = sql.Identifier(schema, table)
    event_id_index = sql.Identifier(_index_name(schema, table, "event_id_idx"))
    event_timestamp_index = sql.Identifier(
        _index_name(schema, table, "event_timestamp_idx")
    )

    with conn.cursor() as cur:
        cur.execute(sql.SQL("CREATE SCHEMA IF NOT EXISTS {}").format(sql.Identifier(schema)))
        cur.execute(
            sql.SQL(
                """
                CREATE TABLE IF NOT EXISTS {} (
                    ingestion_id BIGSERIAL PRIMARY KEY,
                    event_id TEXT NOT NULL,
                    event_type TEXT NOT NULL,
                    event_timestamp TIMESTAMP NOT NULL,
                    created_ts TIMESTAMP NOT NULL,
                    customer_id TEXT NOT NULL,
                    session_id TEXT NOT NULL,
                    device_type TEXT NOT NULL,
                    source TEXT NOT NULL,
                    product_id TEXT,
                    order_id TEXT,
                    quantity INTEGER,
                    price NUMERIC(12, 2),
                    ingested_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
                )
                """
            ).format(table_ref)
        )
        cur.execute(
            sql.SQL("CREATE INDEX IF NOT EXISTS {} ON {} (event_id)").format(
                event_id_index,
                table_ref,
            )
        )
        cur.execute(
            sql.SQL("CREATE INDEX IF NOT EXISTS {} ON {} (event_timestamp)").format(
                event_timestamp_index,
                table_ref,
            )
        )
    conn.commit()


def stream_events_to_postgres(
    config: GeneratorConfig,
    conn: PgConnection,
    *,
    schema: str = "public",
    table: str = "streaming_events",
    max_minutes: int | None = None,
    batch_size: int = 1,
) -> int:
    customers = generate_customers(config)
    products = generate_products(config)
    orders = generate_orders(config, customers)
    events = iter_streaming_events(
        config=config,
        customers=customers,
        products=products,
        orders=orders,
        max_minutes=max_minutes,
    )

    inserted_count = 0
    pending_rows: list[tuple[Any, ...]] = []
    try:
        for event in events:
            pending_rows.append(_event_to_row(event))
            if len(pending_rows) < batch_size:
                continue

            _insert_event_rows(conn, schema=schema, table=table, rows=pending_rows)
            inserted_count += len(pending_rows)
            pending_rows.clear()
            print(f"Inserted {inserted_count} streaming events into {schema}.{table}")
    finally:
        if pending_rows:
            _insert_event_rows(conn, schema=schema, table=table, rows=pending_rows)
            inserted_count += len(pending_rows)
            print(f"Inserted {inserted_count} streaming events into {schema}.{table}")

    return inserted_count


def _insert_event_rows(
    conn: PgConnection,
    *,
    schema: str,
    table: str,
    rows: Iterable[tuple[Any, ...]],
) -> None:
    insert_sql = sql.SQL("INSERT INTO {} ({}) VALUES %s").format(
        sql.Identifier(schema, table),
        sql.SQL(", ").join(sql.Identifier(column) for column in EVENT_COLUMNS),
    )

    with conn.cursor() as cur:
        execute_values(cur, insert_sql, list(rows))
    conn.commit()


def _event_to_row(event: dict[str, Any]) -> tuple[Any, ...]:
    return tuple(event[column] for column in EVENT_COLUMNS)


def _parse_table_name(raw_table_name: str) -> tuple[str, str]:
    parts = raw_table_name.split(".")
    if len(parts) == 1:
        return "public", parts[0]
    if len(parts) == 2:
        return parts[0], parts[1]
    raise ValueError(
        "POSTGRES_STREAMING_EVENTS_TABLE must be a table name or schema.table"
    )


def _index_name(schema: str, table: str, suffix: str) -> str:
    return f"{schema}_{table}_{suffix}"[:63]


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Continuously push generated ecommerce streaming events to PostgreSQL."
    )
    parser.add_argument("--profile", default="dev", help="Generator profile to load.")
    parser.add_argument(
        "--max-minutes",
        type=int,
        default=None,
        help="Stop after this many generated minutes. Omit to stream continuously.",
    )
    parser.add_argument(
        "--batch-size",
        type=int,
        default=int(os.getenv("POSTGRES_BATCH_SIZE", "1")),
        help="Number of events to insert per PostgreSQL transaction.",
    )
    args = parser.parse_args()

    if args.batch_size <= 0:
        raise ValueError("--batch-size must be greater than 0")

    settings = PostgresSettings.from_env()
    config = load_config(args.profile)

    conn = connect_to_postgres(settings)
    try:
        ensure_streaming_events_table(
            conn,
            schema=settings.schema,
            table=settings.table,
        )
        print(
            "Streaming generated ecommerce events to "
            f"{settings.database}.{settings.schema}.{settings.table}. "
            "Press Ctrl+C to stop."
        )
        stream_events_to_postgres(
            config,
            conn,
            schema=settings.schema,
            table=settings.table,
            max_minutes=args.max_minutes,
            batch_size=args.batch_size,
        )
    except KeyboardInterrupt:
        print("Stopped streaming events.")
    finally:
        conn.close()


if __name__ == "__main__":
    main()
