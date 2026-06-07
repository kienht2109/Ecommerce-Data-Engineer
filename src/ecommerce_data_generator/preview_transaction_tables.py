from __future__ import annotations

import argparse
from pprint import pprint

from .config import load_config
from .reference_tables import (
    generate_customers,
    generate_products,
)
from .transaction_tables import (
    count_duplicate_order_item_business_keys,
    generate_order_items,
    generate_orders,
    generate_payments,
)


def main() -> None:
    parser = argparse.ArgumentParser(description="Preview generated transaction tables.")
    parser.add_argument("--profile", default="dev", help="Config profile to load.")
    parser.add_argument("--rows", type=int, default=3, help="Number of rows to preview.")
    args = parser.parse_args()

    config = load_config(args.profile)
    customers = generate_customers(config)
    products = generate_products(config)
    orders = generate_orders(config, customers)
    order_items = generate_order_items(config, orders, products)
    payments = generate_payments(config, orders, order_items)

    hcmc_count = sum(row["shipping_city"] == "HCMC" for row in orders)
    failed_payment_count = sum(row["payment_status"] == "failed" for row in payments)
    old_schema_order_count = sum(row["shipping_method"] is None for row in orders)
    duplicate_item_count = count_duplicate_order_item_business_keys(order_items)

    print(f"Profile: {args.profile}")
    print(f"Orders: {len(orders)}")
    print(f"Order items: {len(order_items)}")
    print(f"Payments: {len(payments)}")
    print(f"HCMC order share: {hcmc_count / len(orders):.2%}")
    print(f"Failed payment share: {failed_payment_count / len(payments):.2%}")
    print(f"Old-schema order share: {old_schema_order_count / len(orders):.2%}")
    print(f"Duplicate order item share: {duplicate_item_count / len(order_items):.2%}")

    print("\nOrder sample:")
    pprint(orders[: args.rows])

    print("\nOrder item sample:")
    pprint(order_items[: args.rows])

    print("\nPayment sample:")
    pprint(payments[: args.rows])


if __name__ == "__main__":
    main()
