from __future__ import annotations

from datetime import datetime, timedelta
from random import Random
from typing import Any

from .config import GeneratorConfig


GENERATION_END_TS = datetime(2025, 12, 31, 23, 59, 59)

CUSTOMER_COUNTRIES = ("VN", "US", "SG", "TH", "MY")
CUSTOMER_SEGMENTS = ("new", "casual", "loyal", "vip")
PRODUCT_CATEGORIES = ("electronics", "fashion", "home", "beauty", "sports")
PRODUCT_BRANDS = ("Anova", "BluePeak", "CoreMart", "DailyNest", "EcoLine")


def generate_customers(config: GeneratorConfig) -> list[dict[str, Any]]:
    rng = Random(config.random_seed)

    customers = []
    for customer_number in range(1, config.n_customers + 1):
        customers.append(
            {
                "customer_id": f"C{customer_number:08d}",
                "signup_ts": _random_timestamp(rng, config.days_history),
                "country": rng.choice(CUSTOMER_COUNTRIES),
                "segment": rng.choice(CUSTOMER_SEGMENTS),
                "marketing_opt_in": rng.random() < 0.55,
            }
        )

    return customers


def generate_products(config: GeneratorConfig) -> list[dict[str, Any]]:
    rng = Random(config.random_seed + 1)

    products = []
    for product_number in range(1, config.n_products + 1):
        category = _choose_product_category(rng, config.skew_ratio_category)
        products.append(
            {
                "product_id": f"P{product_number:08d}",
                "category": category,
                "brand": rng.choice(PRODUCT_BRANDS),
                "base_price": round(rng.uniform(5.0, 2000.0), 2),
                "is_active": rng.random() < 0.95,
                "created_ts": _random_timestamp(rng, config.days_history),
            }
        )

    return products


def _choose_product_category(rng: Random, electronics_ratio: float) -> str:
    if rng.random() < electronics_ratio:
        return "electronics"
    return rng.choice(PRODUCT_CATEGORIES[1:])


def _random_timestamp(rng: Random, days_history: int) -> datetime:
    seconds_history = days_history * 24 * 60 * 60
    seconds_offset = rng.randint(0, seconds_history)
    return GENERATION_END_TS - timedelta(seconds=seconds_offset)
