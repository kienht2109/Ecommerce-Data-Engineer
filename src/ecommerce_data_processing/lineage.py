"""Publish DataHub lineage for the ecommerce lakehouse learning pipeline."""

from __future__ import annotations

import argparse
import json
import os
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from urllib.error import URLError
from urllib.request import Request, urlopen


DEFAULT_DATAHUB_GMS_URL = "http://localhost:8080"
DEFAULT_DATAHUB_ENV = "DEV"
DEFAULT_PLATFORM = "iceberg"
DEFAULT_FLOW_ID = "ecommerce_lakehouse_pipeline"
DEFAULT_ORCHESTRATOR = "just"


@dataclass(frozen=True)
class DatasetRef:
    namespace: str
    table: str

    @property
    def name(self) -> str:
        return f"lakehouse.{self.namespace}.{self.table}"


@dataclass(frozen=True)
class LineageJob:
    job_id: str
    description: str
    inputs: tuple[DatasetRef, ...]
    outputs: tuple[DatasetRef, ...]


BRONZE_CUSTOMERS = DatasetRef("bronze", "raw_customers")
BRONZE_PRODUCTS = DatasetRef("bronze", "raw_products")
BRONZE_ORDERS = DatasetRef("bronze", "raw_orders")
BRONZE_ORDER_ITEMS = DatasetRef("bronze", "raw_order_items")
BRONZE_PAYMENTS = DatasetRef("bronze", "raw_payments")
BRONZE_STREAMING_EVENTS = DatasetRef("bronze", "raw_streaming_events")

SILVER_CUSTOMERS = DatasetRef("silver", "stg_customers")
SILVER_PRODUCTS = DatasetRef("silver", "stg_products")
SILVER_ORDERS = DatasetRef("silver", "stg_orders")
SILVER_ORDER_ITEMS = DatasetRef("silver", "stg_order_items")
SILVER_PAYMENTS = DatasetRef("silver", "stg_payments")
SILVER_STREAMING_EVENTS = DatasetRef("silver", "stg_streaming_events")

GOLD_DIM_CUSTOMER = DatasetRef("gold_ecommerce", "dim_customer")
GOLD_DIM_PRODUCT = DatasetRef("gold_ecommerce", "dim_product")
GOLD_DIM_DATE = DatasetRef("gold_ecommerce", "dim_date")
GOLD_DIM_PAYMENT_METHOD = DatasetRef("gold_ecommerce", "dim_payment_method")
GOLD_DIM_ORDER_STATUS = DatasetRef("gold_ecommerce", "dim_order_status")
GOLD_FACT_ORDER = DatasetRef("gold_ecommerce", "fact_order")
GOLD_FACT_ORDER_ITEM = DatasetRef("gold_ecommerce", "fact_order_item")
GOLD_FACT_PAYMENT_ATTEMPT = DatasetRef("gold_ecommerce", "fact_payment_attempt")
GOLD_OBT_ORDER_PERFORMANCE = DatasetRef("gold_ecommerce", "obt_order_performance")
GOLD_FEAT_CUSTOMER_90D = DatasetRef("gold_ecommerce", "feat_customer_90d")
GOLD_FEAT_STREAM_60M = DatasetRef("gold_ecommerce", "feat_stream_60m")
GOLD_FEAT_CUSTOMER_UNIFIED = DatasetRef("gold_ecommerce", "feat_customer_unified")


LINEAGE_JOBS: tuple[LineageJob, ...] = (
    LineageJob(
        job_id="silver_offline_tables",
        description="Clean offline Bronze reference and transaction tables into Silver staging tables.",
        inputs=(
            BRONZE_CUSTOMERS,
            BRONZE_PRODUCTS,
            BRONZE_ORDERS,
            BRONZE_ORDER_ITEMS,
            BRONZE_PAYMENTS,
        ),
        outputs=(
            SILVER_CUSTOMERS,
            SILVER_PRODUCTS,
            SILVER_ORDERS,
            SILVER_ORDER_ITEMS,
            SILVER_PAYMENTS,
        ),
    ),
    LineageJob(
        job_id="silver_streaming_events",
        description="Parse, standardize, and deduplicate raw Debezium streaming events.",
        inputs=(BRONZE_STREAMING_EVENTS,),
        outputs=(SILVER_STREAMING_EVENTS,),
    ),
    LineageJob(
        job_id="gold_dimensions",
        description="Build Gold dimension tables for customers, products, dates, methods, and statuses.",
        inputs=(
            SILVER_CUSTOMERS,
            SILVER_PRODUCTS,
            SILVER_ORDERS,
            SILVER_PAYMENTS,
        ),
        outputs=(
            GOLD_DIM_CUSTOMER,
            GOLD_DIM_PRODUCT,
            GOLD_DIM_DATE,
            GOLD_DIM_PAYMENT_METHOD,
            GOLD_DIM_ORDER_STATUS,
        ),
    ),
    LineageJob(
        job_id="gold_facts",
        description="Build Gold order, order-item, and payment-attempt fact tables.",
        inputs=(
            SILVER_CUSTOMERS,
            SILVER_PRODUCTS,
            SILVER_ORDERS,
            SILVER_ORDER_ITEMS,
            SILVER_PAYMENTS,
            GOLD_DIM_CUSTOMER,
            GOLD_DIM_PRODUCT,
            GOLD_DIM_DATE,
            GOLD_DIM_PAYMENT_METHOD,
            GOLD_DIM_ORDER_STATUS,
        ),
        outputs=(
            GOLD_FACT_ORDER,
            GOLD_FACT_ORDER_ITEM,
            GOLD_FACT_PAYMENT_ATTEMPT,
        ),
    ),
    LineageJob(
        job_id="gold_obt_order_performance",
        description="Build the denormalized order performance table for BI queries.",
        inputs=(
            GOLD_FACT_ORDER,
            GOLD_FACT_ORDER_ITEM,
            GOLD_FACT_PAYMENT_ATTEMPT,
            GOLD_DIM_CUSTOMER,
            GOLD_DIM_PRODUCT,
            SILVER_ORDERS,
        ),
        outputs=(GOLD_OBT_ORDER_PERFORMANCE,),
    ),
    LineageJob(
        job_id="feat_customer_90d",
        description="Build 90-day offline customer features from Silver orders, items, products, and payments.",
        inputs=(
            SILVER_CUSTOMERS,
            SILVER_PRODUCTS,
            SILVER_ORDERS,
            SILVER_ORDER_ITEMS,
            SILVER_PAYMENTS,
        ),
        outputs=(GOLD_FEAT_CUSTOMER_90D,),
    ),
    LineageJob(
        job_id="feat_stream_60m",
        description="Build rolling streaming customer behavior features from Silver streaming events.",
        inputs=(SILVER_STREAMING_EVENTS,),
        outputs=(GOLD_FEAT_STREAM_60M,),
    ),
    LineageJob(
        job_id="feat_customer_unified",
        description="Join offline and streaming customer features for training and scoring.",
        inputs=(GOLD_FEAT_CUSTOMER_90D, GOLD_FEAT_STREAM_60M),
        outputs=(GOLD_FEAT_CUSTOMER_UNIFIED,),
    ),
)


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Publish or export DataHub lineage for ecommerce lakehouse tables."
    )
    parser.add_argument(
        "--check",
        action="store_true",
        help="Check whether the configured DataHub GMS endpoint is reachable.",
    )
    parser.add_argument(
        "--publish",
        action="store_true",
        help="Publish lineage to DataHub through the REST emitter.",
    )
    parser.add_argument(
        "--output",
        type=Path,
        default=Path("data/reports/datahub_lineage_summary.json"),
        help="Path for the exported lineage evidence summary.",
    )
    parser.add_argument(
        "--gms-url",
        default=os.getenv("DATAHUB_GMS_URL", DEFAULT_DATAHUB_GMS_URL),
        help="DataHub GMS URL, for example http://localhost:8080.",
    )
    parser.add_argument(
        "--env",
        default=os.getenv("DATAHUB_ENV", DEFAULT_DATAHUB_ENV),
        help="DataHub environment/cluster label.",
    )
    args = parser.parse_args()

    if not args.check and not args.publish:
        parser.error("Choose --check or --publish.")

    if args.check:
        check_datahub(args.gms_url)

    if args.publish:
        publish_lineage(gms_url=args.gms_url, env=args.env, output_path=args.output)


def check_datahub(gms_url: str) -> None:
    health_url = gms_url.rstrip("/") + "/health"
    request = Request(health_url, headers={"Accept": "application/json"})
    try:
        with urlopen(request, timeout=10) as response:
            body = response.read().decode("utf-8", errors="replace").strip()
    except URLError as exc:
        raise SystemExit(
            f"DataHub GMS is not reachable at {health_url}: {exc}. "
            "Start it with `just datahub-up`."
        ) from exc

    print(f"DataHub GMS is reachable at {health_url}: {body or response.status}")


def publish_lineage(*, gms_url: str, env: str, output_path: Path) -> None:
    try:
        from datahub.emitter.mce_builder import (
            make_data_flow_urn,
            make_data_job_urn,
            make_dataset_urn,
        )
        from datahub.emitter.mcp import MetadataChangeProposalWrapper
        from datahub.emitter.rest_emitter import DatahubRestEmitter
        from datahub.metadata.schema_classes import (
            DataJobInputOutputClass,
            DatasetLineageTypeClass,
            UpstreamClass,
            UpstreamLineageClass,
        )
    except ModuleNotFoundError as exc:
        raise SystemExit(
            "DataHub SDK is not installed. Run `just install` after pulling this change."
        ) from exc

    emitter = DatahubRestEmitter(gms_server=gms_url)
    emitted_aspects = 0

    def dataset_urn(dataset: DatasetRef) -> str:
        return make_dataset_urn(DEFAULT_PLATFORM, dataset.name, env)

    flow_urn = make_data_flow_urn(DEFAULT_ORCHESTRATOR, DEFAULT_FLOW_ID, env)

    for job in LINEAGE_JOBS:
        input_urns = [dataset_urn(dataset) for dataset in job.inputs]
        output_urns = [dataset_urn(dataset) for dataset in job.outputs]
        job_urn = make_data_job_urn(
            DEFAULT_ORCHESTRATOR,
            DEFAULT_FLOW_ID,
            job.job_id,
            env,
        )

        emitter.emit(
            MetadataChangeProposalWrapper(
                entityUrn=job_urn,
                aspect=DataJobInputOutputClass(
                    inputDatasets=input_urns,
                    outputDatasets=output_urns,
                ),
            )
        )
        emitted_aspects += 1

        for output in job.outputs:
            emitter.emit(
                MetadataChangeProposalWrapper(
                    entityUrn=dataset_urn(output),
                    aspect=UpstreamLineageClass(
                        upstreams=[
                            UpstreamClass(
                                dataset=input_urn,
                                type=DatasetLineageTypeClass.TRANSFORMED,
                            )
                            for input_urn in input_urns
                        ]
                    ),
                )
            )
            emitted_aspects += 1

    summary = build_lineage_summary(gms_url=gms_url, env=env, flow_urn=flow_urn)
    write_summary(summary, output_path)
    print(
        f"Published {emitted_aspects} lineage aspects to {gms_url}. "
        f"Evidence summary: {output_path}"
    )


def build_lineage_summary(
    *,
    gms_url: str,
    env: str,
    flow_urn: str | None = None,
) -> dict[str, object]:
    datasets = sorted(
        {dataset.name for job in LINEAGE_JOBS for dataset in (*job.inputs, *job.outputs)}
    )
    return {
        "generated_at": datetime.now(UTC).isoformat(),
        "datahub_gms_url": gms_url,
        "datahub_env": env,
        "platform": DEFAULT_PLATFORM,
        "data_flow_urn": flow_urn,
        "datasets": datasets,
        "jobs": [
            {
                "job_id": job.job_id,
                "description": job.description,
                "inputs": [dataset.name for dataset in job.inputs],
                "outputs": [dataset.name for dataset in job.outputs],
            }
            for job in LINEAGE_JOBS
        ],
    }


def write_summary(summary: dict[str, object], output_path: Path) -> None:
    output_path.parent.mkdir(parents=True, exist_ok=True)
    output_path.write_text(json.dumps(summary, indent=2) + "\n", encoding="utf-8")


if __name__ == "__main__":
    main()
