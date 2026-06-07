from __future__ import annotations

import csv
from datetime import datetime, time, timedelta
from pathlib import Path
from typing import Any

from .config import GeneratorConfig
from .reference_tables import GENERATION_END_TS


OFFLINE_WINDOW_DAYS = 90
STREAM_COUNT_WINDOW_MINUTES = 30
STREAM_RATIO_WINDOW_MINUTES = 60


def generate_offline_customer_features(
    customers: list[dict[str, Any]],
    products: list[dict[str, Any]],
    orders: list[dict[str, Any]],
    order_items: list[dict[str, Any]],
    payments: list[dict[str, Any]],
    as_of_ts: datetime = GENERATION_END_TS,
    window_days: int = OFFLINE_WINDOW_DAYS,
) -> list[dict[str, Any]]:
    window_start_ts = as_of_ts - timedelta(days=window_days)
    product_categories = _product_categories_by_id(products)
    order_amounts = _order_amounts_by_id(order_items)
    order_categories = _order_categories_by_id(order_items, product_categories)
    payments_by_order = _payments_by_order_id(payments)
    feature_state = _empty_offline_feature_state(customers)

    for order in orders:
        if not window_start_ts <= order["order_timestamp"] <= as_of_ts:
            continue

        customer_id = order["customer_id"]
        state = feature_state[customer_id]
        state["total_orders"] += 1
        state["order_amount_sum"] += order_amounts.get(order["order_id"], 0.0)
        state["categories"].update(order_categories.get(order["order_id"], set()))

        for payment in payments_by_order.get(order["order_id"], []):
            state["payment_count"] += 1
            if payment["payment_status"] == "failed":
                state["failed_payment_count"] += 1

    return [
        _offline_feature_row(customer["customer_id"], feature_state[customer["customer_id"]])
        for customer in customers
    ]


def generate_streaming_customer_features(
    config: GeneratorConfig,
    customers: list[dict[str, Any]],
    events: list[dict[str, Any]],
    as_of_ts: datetime | None = None,
) -> list[dict[str, Any]]:
    stream_as_of_ts = as_of_ts or _max_event_timestamp(events)
    count_window_start_ts = stream_as_of_ts - timedelta(
        minutes=STREAM_COUNT_WINDOW_MINUTES
    )
    ratio_window_start_ts = stream_as_of_ts - timedelta(
        minutes=STREAM_RATIO_WINDOW_MINUTES
    )
    burst_windows = _parse_burst_windows(config.burst_windows)
    feature_state = _empty_streaming_feature_state(customers)

    for event in events:
        customer_id = event["customer_id"]
        if customer_id not in feature_state:
            continue

        event_timestamp = event["event_timestamp"]
        state = feature_state[customer_id]

        if count_window_start_ts <= event_timestamp <= stream_as_of_ts:
            if event["event_type"] == "view":
                state["views_30m"] += 1
            elif event["event_type"] == "add_to_cart":
                state["add_to_cart_30m"] += 1

        if ratio_window_start_ts <= event_timestamp <= stream_as_of_ts:
            if event["event_type"] == "add_to_cart":
                state["add_to_cart_60m"] += 1
            elif event["event_type"] == "purchase":
                state["purchase_60m"] += 1

            if _is_burst_timestamp(event_timestamp, burst_windows):
                state["burst_activity_flag"] = True

    return [
        _streaming_feature_row(customer["customer_id"], feature_state[customer["customer_id"]])
        for customer in customers
    ]


def generate_unified_customer_features(
    customers: list[dict[str, Any]],
    offline_features: list[dict[str, Any]],
    streaming_features: list[dict[str, Any]],
) -> list[dict[str, Any]]:
    offline_by_customer = _rows_by_customer_id(offline_features)
    streaming_by_customer = _rows_by_customer_id(streaming_features)

    unified_features = []
    for customer in customers:
        customer_id = customer["customer_id"]
        unified_features.append(
            {
                "customer_id": customer_id,
                **offline_by_customer[customer_id],
                **streaming_by_customer[customer_id],
            }
        )

    return unified_features


def write_feature_rows_csv(
    rows: list[dict[str, Any]],
    output_file: Path,
) -> None:
    output_file.parent.mkdir(parents=True, exist_ok=True)

    if not rows:
        output_file.write_text("", encoding="utf-8")
        return

    with output_file.open("w", encoding="utf-8", newline="") as csv_file:
        writer = csv.DictWriter(csv_file, fieldnames=list(rows[0]))
        writer.writeheader()
        writer.writerows(rows)


def _empty_offline_feature_state(
    customers: list[dict[str, Any]],
) -> dict[str, dict[str, Any]]:
    return {
        customer["customer_id"]: {
            "total_orders": 0,
            "order_amount_sum": 0.0,
            "categories": set(),
            "payment_count": 0,
            "failed_payment_count": 0,
        }
        for customer in customers
    }


def _empty_streaming_feature_state(
    customers: list[dict[str, Any]],
) -> dict[str, dict[str, Any]]:
    return {
        customer["customer_id"]: {
            "views_30m": 0,
            "add_to_cart_30m": 0,
            "add_to_cart_60m": 0,
            "purchase_60m": 0,
            "burst_activity_flag": False,
        }
        for customer in customers
    }


def _offline_feature_row(
    customer_id: str,
    state: dict[str, Any],
) -> dict[str, Any]:
    total_orders = state["total_orders"]
    payment_count = state["payment_count"]

    average_order_value = (
        round(state["order_amount_sum"] / total_orders, 2) if total_orders else 0.0
    )
    payment_failure_rate = (
        round(state["failed_payment_count"] / payment_count, 4) if payment_count else 0.0
    )

    return {
        "customer_id": customer_id,
        "total_orders_90d": total_orders,
        "average_order_value_90d": average_order_value,
        "distinct_categories_90d": len(state["categories"]),
        "payment_failure_rate_90d": payment_failure_rate,
    }


def _streaming_feature_row(
    customer_id: str,
    state: dict[str, Any],
) -> dict[str, Any]:
    add_to_cart_60m = state["add_to_cart_60m"]
    cart_to_purchase_ratio = (
        round(state["purchase_60m"] / add_to_cart_60m, 4)
        if add_to_cart_60m
        else 0.0
    )

    return {
        "customer_id": customer_id,
        "views_30m": state["views_30m"],
        "add_to_cart_30m": state["add_to_cart_30m"],
        "cart_to_purchase_ratio_60m": cart_to_purchase_ratio,
        "burst_activity_flag": state["burst_activity_flag"],
    }


def _product_categories_by_id(products: list[dict[str, Any]]) -> dict[str, str]:
    return {product["product_id"]: product["category"] for product in products}


def _order_amounts_by_id(order_items: list[dict[str, Any]]) -> dict[str, float]:
    order_amounts: dict[str, float] = {}
    for item in order_items:
        line_amount = item["quantity"] * item["unit_price"] - item["discount_amount"]
        order_amounts[item["order_id"]] = round(
            order_amounts.get(item["order_id"], 0.0) + line_amount,
            2,
        )
    return order_amounts


def _order_categories_by_id(
    order_items: list[dict[str, Any]],
    product_categories: dict[str, str],
) -> dict[str, set[str]]:
    order_categories: dict[str, set[str]] = {}
    for item in order_items:
        category = product_categories[item["product_id"]]
        order_categories.setdefault(item["order_id"], set()).add(category)
    return order_categories


def _payments_by_order_id(
    payments: list[dict[str, Any]],
) -> dict[str, list[dict[str, Any]]]:
    payments_by_order: dict[str, list[dict[str, Any]]] = {}
    for payment in payments:
        payments_by_order.setdefault(payment["order_id"], []).append(payment)
    return payments_by_order


def _max_event_timestamp(events: list[dict[str, Any]]) -> datetime:
    if not events:
        return GENERATION_END_TS
    return max(event["event_timestamp"] for event in events)


def _rows_by_customer_id(rows: list[dict[str, Any]]) -> dict[str, dict[str, Any]]:
    rows_by_customer = {}
    for row in rows:
        row_without_key = row.copy()
        customer_id = row_without_key.pop("customer_id")
        rows_by_customer[customer_id] = row_without_key
    return rows_by_customer


def _parse_burst_windows(raw_windows: tuple[str, ...]) -> tuple[tuple[time, time], ...]:
    burst_windows = []
    for raw_window in raw_windows:
        start_raw, end_raw = raw_window.split("-", maxsplit=1)
        burst_windows.append(
            (
                datetime.strptime(start_raw, "%H:%M").time(),
                datetime.strptime(end_raw, "%H:%M").time(),
            )
        )
    return tuple(burst_windows)


def _is_burst_timestamp(
    event_timestamp: datetime,
    burst_windows: tuple[tuple[time, time], ...],
) -> bool:
    event_time = event_timestamp.time().replace(second=0, microsecond=0)
    return any(start <= event_time < end for start, end in burst_windows)
