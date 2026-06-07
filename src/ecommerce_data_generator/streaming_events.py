from __future__ import annotations

import json
from collections.abc import Iterator
from datetime import datetime, time, timedelta
from pathlib import Path
from random import Random
from typing import Any
import time as time_module

from .config import GeneratorConfig
from .reference_tables import GENERATION_END_TS


EVENT_TYPES = ("view", "add_to_cart", "checkout", "purchase", "payment_failed")
DEVICE_TYPES = ("mobile", "desktop", "tablet")
SOURCES = ("app", "web")


def generate_streaming_events(
    config: GeneratorConfig,
    customers: list[dict[str, Any]],
    products: list[dict[str, Any]],
    orders: list[dict[str, Any]],
    max_minutes: int | None = None,
) -> Iterator[dict[str, Any]]:
    total_minutes = config.days_history * 24 * 60
    minutes_to_generate = min(total_minutes, max_minutes or total_minutes)

    return iter_streaming_events(
            config=config,
            customers=customers,
            products=products,
            orders=orders,
            max_minutes=minutes_to_generate,
            start_ts=GENERATION_END_TS - timedelta(minutes=minutes_to_generate),
    )


def iter_streaming_events(
    config: GeneratorConfig,
    customers: list[dict[str, Any]],
    products: list[dict[str, Any]],
    orders: list[dict[str, Any]],
    max_minutes: int | None = None,
    start_ts: datetime | None = None,
) -> Iterator[dict[str, Any]]:
    rng = Random(config.random_seed + 5)
    stream_start_ts = start_ts or GENERATION_END_TS - timedelta(days=config.days_history)
    burst_windows = _parse_burst_windows(config.burst_windows)
    scheduled_duplicates: dict[int, list[dict[str, Any]]] = {}

    event_number = 1
    minute_offset = 0
    while max_minutes is None or minute_offset < max_minutes:
        minute_ts = stream_start_ts + timedelta(minutes=minute_offset)
        for duplicate_event in scheduled_duplicates.pop(minute_offset, []):
            yield duplicate_event

        events_this_minute = _events_per_minute(config, minute_ts, burst_windows)
        for _ in range(events_this_minute):
            event_timestamp = minute_ts + timedelta(seconds=rng.randint(0, 59))
            event = _build_event(
                rng=rng,
                event_number=event_number,
                event_timestamp=event_timestamp,
                customers=customers,
                products=products,
                orders=orders,
            )
            _apply_late_arrival(rng, config, event)
            yield event
            duplicate_result = _build_duplicate_event(rng, config, event)
            if duplicate_result is not None:
                duplicate_delay_minutes, duplicate_event = duplicate_result
                if duplicate_delay_minutes == 0:
                    yield duplicate_event
                else:
                    scheduled_duplicates.setdefault(
                        minute_offset + duplicate_delay_minutes, []
                    ).append(duplicate_event)

            event_number += 1

        minute_offset += 1
        time_module.sleep(1)

    while scheduled_duplicates:
        next_minute_offset = min(scheduled_duplicates)
        for duplicate_event in scheduled_duplicates.pop(next_minute_offset):
            yield duplicate_event
        time_module.sleep(1)


def write_streaming_events_jsonl(
    events: Iterator[dict[str, Any]],
    output_dir: Path,
) -> dict[str, int]:
    output_dir.mkdir(parents=True, exist_ok=True)
    open_files: dict[str, Any] = {}
    row_counts: dict[str, int] = {}

    try:
        for event in events:
            event_date = event["event_timestamp"].date().isoformat()
            output_file = output_dir / f"event_date={event_date}" / "events.jsonl"

            if event_date not in open_files:
                output_file.parent.mkdir(parents=True, exist_ok=True)
                open_files[event_date] = output_file.open("w", encoding="utf-8")

            open_files[event_date].write(json.dumps(_json_ready_event(event)) + "\n")
            row_counts[event_date] = row_counts.get(event_date, 0) + 1
    finally:
        for output_file in open_files.values():
            output_file.close()

    return row_counts


def _build_event(
    rng: Random,
    event_number: int,
    event_timestamp: datetime,
    customers: list[dict[str, Any]],
    products: list[dict[str, Any]],
    orders: list[dict[str, Any]],
) -> dict[str, Any]:
    event_type = rng.choices(EVENT_TYPES, weights=(0.62, 0.20, 0.08, 0.07, 0.03), k=1)[0]
    customer_id = rng.choice(customers)["customer_id"]
    product = rng.choice(products)
    order = rng.choice(orders)

    event = {
        "event_id": f"E{event_number:012d}",
        "event_type": event_type,
        "event_timestamp": event_timestamp,
        "created_ts": event_timestamp,
        "customer_id": customer_id,
        "session_id": _session_id(customer_id, event_timestamp),
        "device_type": rng.choice(DEVICE_TYPES),
        "source": rng.choice(SOURCES),
        "product_id": None,
        "order_id": None,
        "quantity": None,
        "price": None,
    }

    if event_type in {"view", "add_to_cart"}:
        event["product_id"] = product["product_id"]

    if event_type == "add_to_cart":
        event["quantity"] = rng.randint(1, 3)
        event["price"] = product["base_price"]

    if event_type in {"checkout", "purchase", "payment_failed"}:
        event["product_id"] = product["product_id"]
        event["quantity"] = rng.randint(1, 3)
        event["price"] = product["base_price"]
        event["order_id"] = order["order_id"]

    return event


def _session_id(customer_id: str, event_timestamp: datetime) -> str:
    session_bucket = event_timestamp.strftime("%Y%m%d%H")
    return f"S{customer_id[1:]}{session_bucket}"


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


def _events_per_minute(
    config: GeneratorConfig,
    minute_ts: datetime,
    burst_windows: tuple[tuple[time, time], ...],
) -> int:
    if _is_burst_minute(minute_ts, burst_windows):
        return config.base_events_per_min * config.burst_multiplier
    return config.base_events_per_min


def _is_burst_minute(
    minute_ts: datetime,
    burst_windows: tuple[tuple[time, time], ...],
) -> bool:
    minute_time = minute_ts.time().replace(second=0, microsecond=0)
    return any(start <= minute_time < end for start, end in burst_windows)


def _apply_late_arrival(
    rng: Random,
    config: GeneratorConfig,
    event: dict[str, Any],
) -> None:
    if rng.random() >= config.late_arrival_rate:
        return

    min_delay, max_delay = config.late_delay_min_max
    event["created_ts"] = event["event_timestamp"] + timedelta(
        minutes=rng.randint(min_delay, max_delay)
    )


def _build_duplicate_event(
    rng: Random,
    config: GeneratorConfig,
    event: dict[str, Any],
) -> tuple[int, dict[str, Any]] | None:
    if rng.random() >= config.duplicate_rate_stream:
        return None

    duplicate_event = event.copy()
    duplicate_delay_minutes = 0 if rng.random() < 0.5 else rng.randint(1, 3)
    duplicate_event["created_ts"] = event["created_ts"] + timedelta(
        minutes=duplicate_delay_minutes
    )

    return duplicate_delay_minutes, duplicate_event


def _json_ready_event(event: dict[str, Any]) -> dict[str, Any]:
    json_ready = {}
    for field_name, value in event.items():
        if isinstance(value, datetime):
            json_ready[field_name] = value.isoformat()
        else:
            json_ready[field_name] = value
    return json_ready
