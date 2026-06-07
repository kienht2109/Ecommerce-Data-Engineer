from __future__ import annotations

import argparse
from pprint import pprint

from .config import load_config
from .reference_tables import (
    generate_customers,
    generate_products,
)


def main() -> None:
    parser = argparse.ArgumentParser(description="Preview generated reference tables.")
    parser.add_argument("--profile", default="dev", help="Config profile to load.")
    parser.add_argument("--rows", type=int, default=3, help="Number of rows to preview.")
    args = parser.parse_args()

    config = load_config(args.profile)
    customers = generate_customers(config)
    products = generate_products(config)

    electronics_count = sum(row["category"] == "electronics" for row in products)
    electronics_share = electronics_count / len(products)

    print(f"Profile: {args.profile}")
    print(f"Customers: {len(customers)}")
    print(f"Products: {len(products)}")
    print(f"Electronics product share: {electronics_share:.2%}")

    print("\nCustomer sample:")
    pprint(customers[: args.rows])

    print("\nProduct sample:")
    pprint(products[: args.rows])


if __name__ == "__main__":
    main()
