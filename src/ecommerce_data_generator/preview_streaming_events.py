from __future__ import annotations

import argparse
from collections import Counter
from pprint import pprint

from .config import load_config
from .reference_tables import (
    generate_customers,
    generate_products,
)
from .streaming_events import generate_streaming_events
from .transaction_tables import generate_orders


def main() -> None:
    parser = argparse.ArgumentParser(description="Preview generated streaming events.")
    parser.add_argument("--profile", default="dev", help="Config profile to load.")
    parser.add_argument("--minutes", type=int, default=5, help="Minutes to preview.")
    parser.add_argument("--rows", type=int, default=3, help="Number of rows to preview.")
    args = parser.parse_args()

    config = load_config(args.profile)
    customers = generate_customers(config)
    products = generate_products(config)
    orders = generate_orders(config, customers)
    events = generate_streaming_events(
        config=config,
        customers=customers,
        products=products,
        orders=orders,
        max_minutes=args.minutes,
    )

    event_type_counts = Counter(row["event_type"] for row in events)
    source_counts = Counter(row["source"] for row in events)
    device_counts = Counter(row["device_type"] for row in events)
    event_id_counts = Counter(row["event_id"] for row in events)
    duplicate_rows = sum(count - 1 for count in event_id_counts.values() if count > 1)
    late_rows = sum(row["created_ts"] > row["event_timestamp"] for row in events)

    print(f"Profile: {args.profile}")
    print(f"Minutes generated: {args.minutes}")
    print(f"Events: {len(events)}")
    print(f"Unique event IDs: {len(event_id_counts)}")
    print(f"Duplicate rows: {duplicate_rows}")
    print(f"Late rows: {late_rows}")
    print(f"Event types: {dict(event_type_counts)}")
    print(f"Sources: {dict(source_counts)}")
    print(f"Devices: {dict(device_counts)}")

    print("\nEvent sample:")
    pprint(events[: args.rows])


if __name__ == "__main__":
    main()
