from __future__ import annotations

import argparse
from datetime import datetime, timedelta
from pathlib import Path
from pprint import pprint
from typing import Any

from .config import load_config
from .feature_engineering import (
    generate_offline_customer_features,
    generate_streaming_customer_features,
    generate_unified_customer_features,
    write_feature_rows_csv,
)
from .reference_tables import (
    GENERATION_END_TS,
    generate_customers,
    generate_products,
)
from .streaming_events import iter_streaming_events
from .transaction_tables import (
    generate_order_items,
    generate_orders,
    generate_payments,
)


DEFAULT_STREAM_AS_OF_TS = GENERATION_END_TS.replace(
    hour=20,
    minute=20,
    second=0,
    microsecond=0,
)


def main() -> None:
    parser = argparse.ArgumentParser(description="Preview generated feature tables.")
    parser.add_argument("--profile", default="dev", help="Config profile to load.")
    parser.add_argument(
        "--stream-minutes",
        type=int,
        default=90,
        help="Simulated stream minutes before --stream-as-of.",
    )
    parser.add_argument(
        "--stream-as-of",
        default=DEFAULT_STREAM_AS_OF_TS.isoformat(),
        help="Timestamp used as the rolling stream feature cutoff.",
    )
    parser.add_argument("--rows", type=int, default=5, help="Number of rows to preview.")
    parser.add_argument(
        "--output-dir",
        type=Path,
        default=None,
        help="Optional directory for writing feature CSV files.",
    )
    args = parser.parse_args()

    config = load_config(args.profile)
    stream_as_of_ts = datetime.fromisoformat(args.stream_as_of)

    customers = generate_customers(config)
    products = generate_products(config)
    orders = generate_orders(config, customers)
    order_items = generate_order_items(config, orders, products)
    payments = generate_payments(config, orders, order_items)

    stream_start_ts = stream_as_of_ts - timedelta(minutes=args.stream_minutes)
    events = list(
        iter_streaming_events(
            config=config,
            customers=customers,
            products=products,
            orders=orders,
            max_minutes=args.stream_minutes,
            start_ts=stream_start_ts,
        )
    )

    offline_features = generate_offline_customer_features(
        customers=customers,
        products=products,
        orders=orders,
        order_items=order_items,
        payments=payments,
    )
    streaming_features = generate_streaming_customer_features(
        config=config,
        customers=customers,
        events=events,
        as_of_ts=stream_as_of_ts,
    )
    unified_features = generate_unified_customer_features(
        customers=customers,
        offline_features=offline_features,
        streaming_features=streaming_features,
    )

    customers_with_orders = sum(
        row["total_orders_90d"] > 0 for row in offline_features
    )
    customers_with_stream_activity = sum(
        row["views_30m"] + row["add_to_cart_30m"] > 0 for row in streaming_features
    )
    customers_with_burst_activity = sum(
        row["burst_activity_flag"] for row in streaming_features
    )

    print(f"Profile: {args.profile}")
    print(f"Customers: {len(customers)}")
    print(f"Stream events: {len(events)}")
    print(f"Stream as-of: {stream_as_of_ts.isoformat()}")
    print(f"Offline feature rows: {len(offline_features)}")
    print(f"Streaming feature rows: {len(streaming_features)}")
    print(f"Unified feature rows: {len(unified_features)}")
    print(f"Customers with orders: {customers_with_orders}")
    print(f"Customers with stream activity: {customers_with_stream_activity}")
    print(f"Customers with burst activity: {customers_with_burst_activity}")

    if args.output_dir is not None:
        write_feature_rows_csv(
            offline_features,
            args.output_dir / "offline_customer_features.csv",
        )
        write_feature_rows_csv(
            streaming_features,
            args.output_dir / "streaming_customer_features.csv",
        )
        write_feature_rows_csv(
            unified_features,
            args.output_dir / "unified_customer_features.csv",
        )
        print(f"Feature files written to: {args.output_dir}")

    print("\nUnified feature sample:")
    pprint(_sample_rows(unified_features, args.rows))


def _sample_rows(
    unified_features: list[dict[str, Any]],
    row_count: int,
) -> list[dict[str, Any]]:
    return sorted(
        unified_features,
        key=lambda row: (
            row["total_orders_90d"],
            row["views_30m"] + row["add_to_cart_30m"],
        ),
        reverse=True,
    )[:row_count]


if __name__ == "__main__":
    main()
