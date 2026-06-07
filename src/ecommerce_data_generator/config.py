from __future__ import annotations

from dataclasses import dataclass
from datetime import date, datetime
from pathlib import Path
from typing import Any

import yaml


DEFAULT_CONFIG_PATH = Path(__file__).with_name("config.yaml")


@dataclass(frozen=True)
class GeneratorConfig:
    n_customers: int
    n_products: int
    days_history: int
    skew_ratio_city: float
    skew_ratio_category: float
    duplicate_rate_offline: float
    schema_change_date: date
    base_events_per_min: int
    burst_multiplier: int
    burst_windows: tuple[str, ...]
    late_arrival_rate: float
    late_delay_min_max: tuple[int, int]
    duplicate_rate_stream: float
    random_seed: int

    @classmethod
    def from_mapping(cls, raw_config: dict[str, Any]) -> "GeneratorConfig":
        config = cls(
            n_customers=raw_config["n_customers"],
            n_products=raw_config["n_products"],
            days_history=raw_config["days_history"],
            skew_ratio_city=raw_config["skew_ratio_city"],
            skew_ratio_category=raw_config["skew_ratio_category"],
            duplicate_rate_offline=raw_config["duplicate_rate_offline"],
            schema_change_date=_parse_date(raw_config["schema_change_date"]),
            base_events_per_min=raw_config["base_events_per_min"],
            burst_multiplier=raw_config["burst_multiplier"],
            burst_windows=tuple(raw_config["burst_windows"]),
            late_arrival_rate=raw_config["late_arrival_rate"],
            late_delay_min_max=tuple(raw_config["late_delay_min_max"]),
            duplicate_rate_stream=raw_config["duplicate_rate_stream"],
            random_seed=raw_config["random_seed"],
        )
        config.validate()
        return config

    def validate(self) -> None:
        _require_positive("n_customers", self.n_customers)
        _require_positive("n_products", self.n_products)
        _require_positive("days_history", self.days_history)
        _require_positive("base_events_per_min", self.base_events_per_min)
        _require_positive("burst_multiplier", self.burst_multiplier)

        _require_rate("skew_ratio_city", self.skew_ratio_city)
        _require_rate("skew_ratio_category", self.skew_ratio_category)
        _require_rate("duplicate_rate_offline", self.duplicate_rate_offline)
        _require_rate("late_arrival_rate", self.late_arrival_rate)
        _require_rate("duplicate_rate_stream", self.duplicate_rate_stream)

        if len(self.late_delay_min_max) != 2:
            raise ValueError("late_delay_min_max must contain exactly two values")

        min_delay, max_delay = self.late_delay_min_max
        _require_positive("late_delay_min_max[0]", min_delay)
        _require_positive("late_delay_min_max[1]", max_delay)
        if min_delay > max_delay:
            raise ValueError("late_delay_min_max minimum cannot be greater than maximum")

        if not self.burst_windows:
            raise ValueError("burst_windows must contain at least one window")
        for burst_window in self.burst_windows:
            _validate_burst_window(burst_window)


def load_config(profile: str = "dev", path: Path = DEFAULT_CONFIG_PATH) -> GeneratorConfig:
    with path.open("r", encoding="utf-8") as config_file:
        raw_file = yaml.safe_load(config_file)

    profiles = raw_file["profiles"]
    if profile not in profiles:
        available_profiles = ", ".join(sorted(profiles))
        raise ValueError(
            f"Unknown profile '{profile}'. Available profiles: {available_profiles}"
        )

    return GeneratorConfig.from_mapping(profiles[profile])


def _parse_date(value: str) -> date:
    return date.fromisoformat(value)


def _require_positive(name: str, value: int) -> None:
    if value <= 0:
        raise ValueError(f"{name} must be greater than 0")


def _require_rate(name: str, value: float) -> None:
    if not 0 <= value <= 1:
        raise ValueError(f"{name} must be between 0 and 1")


def _validate_burst_window(value: str) -> None:
    start_raw, end_raw = value.split("-", maxsplit=1)
    start = datetime.strptime(start_raw, "%H:%M").time()
    end = datetime.strptime(end_raw, "%H:%M").time()
    if start >= end:
        raise ValueError(f"burst window must start before it ends: {value}")
