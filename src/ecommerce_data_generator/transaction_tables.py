from __future__ import annotations

from datetime import datetime, timedelta
from random import Random
from typing import Any

from .config import GeneratorConfig
from .reference_tables import GENERATION_END_TS


ORDERS_PER_CUSTOMER_30D = 1.2
ORDER_STATUSES = ("completed", "cancelled", "returned")
SHIPPING_CITIES = ("HCMC", "Hanoi", "Da Nang", "Can Tho", "Hai Phong")
SHIPPING_METHODS = ("standard", "express", "same_day")
COUPON_CODES = (None, None, None, "WELCOME10", "FREESHIP", "VIP15")
PAYMENT_METHODS = ("card", "bank_transfer", "e_wallet", "cod")


def generate_orders(
    config: GeneratorConfig, customers: list[dict[str, Any]]
) -> list[dict[str, Any]]:
    rng = Random(config.random_seed + 2)
    n_orders = _estimate_order_count(config)
    schema_change_ts = _schema_change_timestamp(config)

    orders = []
    for order_number in range(1, n_orders + 1):
        order_timestamp = _random_timestamp(rng, config.days_history)
        uses_old_schema = order_timestamp < schema_change_ts
        orders.append(
            {
                "order_id": f"O{order_number:09d}",
                "customer_id": rng.choice(customers)["customer_id"],
                "order_timestamp": order_timestamp,
                "order_date": order_timestamp.date().isoformat(),
                "status": _choose_order_status(rng),
                "shipping_city": _choose_shipping_city(rng, config.skew_ratio_city),
                "shipping_method": None if uses_old_schema else rng.choice(SHIPPING_METHODS),
                "coupon_code": None if uses_old_schema else rng.choice(COUPON_CODES),
            }
        )

    return orders


def generate_order_items(
    config: GeneratorConfig,
    orders: list[dict[str, Any]],
    products: list[dict[str, Any]],
) -> list[dict[str, Any]]:
    rng = Random(config.random_seed + 3)

    order_items = []
    order_item_number = 1
    for order in orders:
        for product in rng.sample(products, k=rng.randint(1, min(4, len(products)))):
            quantity = rng.randint(1, 5)
            unit_price = product["base_price"]
            discount_amount = _calculate_discount(rng, quantity, unit_price)
            order_items.append(
                {
                    "order_item_id": f"OI{order_item_number:010d}",
                    "order_id": order["order_id"],
                    "product_id": product["product_id"],
                    "quantity": quantity,
                    "unit_price": unit_price,
                    "discount_amount": discount_amount,
                }
            )
            order_item_number += 1

    duplicate_count = round(len(order_items) * config.duplicate_rate_offline)
    duplicate_candidates = rng.sample(order_items, k=duplicate_count)
    for duplicate_item in duplicate_candidates:
        duplicated_row = duplicate_item.copy()
        duplicated_row["order_item_id"] = f"OI{order_item_number:010d}"
        order_items.append(duplicated_row)
        order_item_number += 1

    return order_items


def count_duplicate_order_item_business_keys(
    order_items: list[dict[str, Any]]
) -> int:
    seen_keys = set()
    duplicate_count = 0

    for item in order_items:
        business_key = (
            item["order_id"],
            item["product_id"],
            item["quantity"],
            item["unit_price"],
        )
        if business_key in seen_keys:
            duplicate_count += 1
        else:
            seen_keys.add(business_key)

    return duplicate_count


def generate_payments(
    config: GeneratorConfig,
    orders: list[dict[str, Any]],
    order_items: list[dict[str, Any]],
) -> list[dict[str, Any]]:
    rng = Random(config.random_seed + 4)
    order_amounts = _calculate_order_amounts(order_items)

    payments = []
    payment_number = 1
    for order in orders:
        payment_timestamp = order["order_timestamp"] + timedelta(minutes=rng.randint(1, 30))
        payments.append(
            {
                "payment_id": f"PM{payment_number:010d}",
                "order_id": order["order_id"],
                "payment_timestamp": payment_timestamp,
                "payment_date": payment_timestamp.date().isoformat(),
                "payment_method": rng.choice(PAYMENT_METHODS),
                "amount": order_amounts[order["order_id"]],
                "payment_status": _choose_payment_status(rng, order["status"]),
            }
        )
        payment_number += 1

    return payments


def _estimate_order_count(config: GeneratorConfig) -> int:
    history_months = config.days_history / 30
    return max(1, round(config.n_customers * history_months * ORDERS_PER_CUSTOMER_30D))


def _schema_change_timestamp(config: GeneratorConfig) -> datetime:
    generation_start_ts = GENERATION_END_TS - timedelta(days=config.days_history)
    configured_schema_change_ts = datetime.combine(
        config.schema_change_date,
        datetime.min.time(),
    )

    if generation_start_ts < configured_schema_change_ts < GENERATION_END_TS:
        return configured_schema_change_ts

    return generation_start_ts + timedelta(days=config.days_history * 0.60)


def _choose_order_status(rng: Random) -> str:
    return rng.choices(ORDER_STATUSES, weights=(0.90, 0.07, 0.03), k=1)[0]


def _choose_shipping_city(rng: Random, hcmc_ratio: float) -> str:
    if rng.random() < hcmc_ratio:
        return "HCMC"
    return rng.choice(SHIPPING_CITIES[1:])


def _calculate_discount(rng: Random, quantity: int, unit_price: float) -> float:
    discount_rate = rng.choices((0.0, 0.05, 0.10), weights=(0.75, 0.20, 0.05), k=1)[0]
    return round(quantity * unit_price * discount_rate, 2)


def _calculate_order_amounts(order_items: list[dict[str, Any]]) -> dict[str, float]:
    order_amounts: dict[str, float] = {}
    for item in order_items:
        line_amount = item["quantity"] * item["unit_price"] - item["discount_amount"]
        order_amounts[item["order_id"]] = round(
            order_amounts.get(item["order_id"], 0.0) + line_amount,
            2,
        )
    return order_amounts


def _choose_payment_status(rng: Random, order_status: str) -> str:
    if order_status == "cancelled":
        return "failed"
    return rng.choices(("success", "failed"), weights=(0.94, 0.06), k=1)[0]


def _random_timestamp(rng: Random, days_history: int) -> datetime:
    seconds_history = days_history * 24 * 60 * 60
    seconds_offset = rng.randint(0, seconds_history)
    return GENERATION_END_TS - timedelta(seconds=seconds_offset)
