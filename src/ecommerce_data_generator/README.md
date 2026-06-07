# Ecommerce Data Generator Quality Report

This package generates deterministic synthetic ecommerce data for the local
lakehouse pipeline. It follows the requirements in
[`ecommerce/01_data_generator.md`](../../ecommerce/01_data_generator.md): offline
reference and transaction data, streaming clickstream events, realistic data
quality challenges, and customer feature tables.

The generator is intentionally not perfectly clean. It creates skew, high-cardinality
identifiers, schema evolution, duplicate rows, late arrivals, burst traffic, and
duplicate stream events so the downstream Bronze, Silver, and Gold jobs have
meaningful work to do.

## Generator Scope

| Area | Implemented tables or events | Module |
| --- | --- | --- |
| Reference data | `customers`, `products` | `reference_tables.py` |
| Transactions | `orders`, `order_items`, `payments` | `transaction_tables.py` |
| Streaming events | `view`, `add_to_cart`, `checkout`, `purchase`, `payment_failed` | `streaming_events.py` |
| Features | offline 90-day, streaming rolling-window, unified customer features | `feature_engineering.py` |
| Bronze export | offline raw tables to Iceberg/MinIO | `export_offline_to_minio.py` |
| PostgreSQL streaming | continuous event inserts into `public.streaming_events` | `data_generator.py` |

## Profiles

Profiles are configured in [`config.yaml`](config.yaml).

| Profile | Purpose | Scale |
| --- | --- | --- |
| `dev` | Small deterministic local validation | 100 customers, 50 products, 7 history days |
| `full` | Requirement-scale synthetic workload | 120,000 customers, 45,000 products, 180 history days |

Both profiles use the same quality settings:

| Setting | Value | Purpose |
| --- | --- | --- |
| `skew_ratio_city` | `0.85` | Most orders ship to HCMC |
| `skew_ratio_category` | `0.80` | Most products are electronics |
| `duplicate_rate_offline` | `0.02` | Duplicate `order_items` business keys |
| `schema_change_date` | `2025-07-01` | Old orders may miss new fields |
| `late_arrival_rate` | `0.12` | Stream records can arrive late |
| `duplicate_rate_stream` | `0.015` | Stream events can repeat |
| `burst_windows` | `12:00-12:20`, `20:00-20:20` | Traffic spikes |
| `random_seed` | `42` | Reproducible output |

## Offline Data Quality

### Table Design

| Table | Grain | Key columns |
| --- | --- | --- |
| `customers` | one row per customer | `customer_id` |
| `products` | one row per product | `product_id` |
| `orders` | one row per order | `order_id`, `customer_id`, `order_date` |
| `order_items` | one row per order line | `order_item_id`, `order_id`, `product_id` |
| `payments` | one row per payment attempt | `payment_id`, `order_id`, `payment_date` |

Offline Bronze exports add ingestion metadata:

- `source_profile`
- `batch_id`
- `ingest_ts`

### Quality Requirements And Evidence

The following snapshot was generated with the deterministic `dev` profile.

| Requirement | Target | Observed `dev` result | Notes |
| --- | --- | --- | --- |
| Product category skew | about 80% electronics | 41 of 50 products, 82.00% | Implemented in `_choose_product_category` |
| Shipping city skew | about 85% HCMC orders | 22 of 28 orders, 78.57% | Small `dev` sample varies around target |
| High-cardinality customers | mostly unique IDs | 100 rows, 100 distinct IDs | `C00000001` style IDs |
| High-cardinality products | mostly unique IDs | 50 rows, 50 distinct IDs | `P00000001` style IDs |
| High-cardinality orders | mostly unique IDs | 28 rows, 28 distinct IDs | `O000000001` style IDs |
| Schema evolution | older orders miss new fields | 19 orders missing `shipping_method`; 24 missing `coupon_code` | `shipping_method` and `coupon_code` are nullable |
| Offline duplicates | about 2% duplicate business keys | 69 order item rows, 68 distinct business keys, 1 duplicate row | Duplicate key: `order_id`, `product_id`, `quantity`, `unit_price` |
| Dedup expectation | duplicates removable by business key | 69 rows before, 68 after dedup | Silver keeps a clean staging surface |

The `full` profile uses the same ratios with a much larger sample, so observed
percentages should sit closer to the configured targets.

## Streaming Data Quality

### Event Schema

All streaming records use one unified event schema:

| Field group | Columns |
| --- | --- |
| Identity | `event_id`, `event_type` |
| Time | `event_timestamp`, `created_ts` |
| Customer/session | `customer_id`, `session_id`, `device_type`, `source` |
| Optional commerce context | `product_id`, `order_id`, `quantity`, `price` |

`event_timestamp` is event time. `created_ts` is record creation time, and is
later than `event_timestamp` when the generator injects late arrivals.

### Quality Requirements And Evidence

The following snapshot uses the `dev` profile for 30 generated minutes from
`2025-12-31 11:55:00` to `2025-12-31 12:25:00`, crossing the `12:00-12:20`
burst window.

| Requirement | Target | Observed `dev` result | Notes |
| --- | --- | --- | --- |
| Baseline traffic | 5 events/min in `dev` | non-burst minutes use 5 events/min | `full` uses 100 events/min |
| Burst traffic | 3x in `dev` | burst minutes use 15 events/min | `full` uses 30x, or 3000 events/min |
| Late arrivals | about 12% | 40 of 357 rows, 11.20% | Delay range is 5 to 45 minutes |
| Duplicate stream events | about 1.5% | 7 duplicate rows, 1.96% | Same `event_id`, immediate or 1 to 3 minute delay |
| Burst-window activity | visible spike | 305 of 357 rows, 85.43% | Window intentionally sampled around noon burst |
| Event mix | realistic funnel | view: 230, add_to_cart: 70, checkout: 22, purchase: 27, payment_failed: 8 | Weighted event choices |
| Source mix | app/web | web: 187, app: 170 | Random source assignment |
| Device mix | mobile/desktop/tablet | desktop: 133, mobile: 102, tablet: 122 | Random device assignment |

The streaming path can be emitted as JSONL with `write_streaming_events_jsonl`,
or inserted continuously into PostgreSQL with `data_generator.py` so Debezium can
publish CDC records to Kafka.

## Optional Problems Chosen

Two optional data problems are implemented:

| Optional problem | Implementation | Why it matters downstream |
| --- | --- | --- |
| Offline duplicates | `generate_order_items` duplicates rows with a new `order_item_id` but the same order/product/quantity/price business key | Silver jobs must deduplicate by business meaning, not only row ID |
| Streaming duplicates | `_build_duplicate_event` repeats the same `event_id`, either immediately or after 1 to 3 minutes | Streaming Silver must handle duplicate events and delayed repeats |

## Feature Design

Feature generation is included so the synthetic data supports both analytics and
machine-learning style tables.

| Feature group | Output columns | Window |
| --- | --- | --- |
| Offline customer features | `total_orders_90d`, `average_order_value_90d`, `distinct_categories_90d`, `payment_failure_rate_90d` | 90 days |
| Streaming customer features | `views_30m`, `add_to_cart_30m`, `cart_to_purchase_ratio_60m`, `burst_activity_flag` | 30 and 60 minutes |
| Unified customer features | offline and streaming features joined by `customer_id` | generated from both feature sets |

The lakehouse Gold jobs map these concepts into production-style names such as
`feat_customer_90d`, `feat_stream_60m`, and `feat_customer_unified`.

## Output Formats

The original requirement mentions Parquet for offline data and JSON or Avro for
streaming data. This implementation supports the same practical outputs through
the local lakehouse stack:

| Data | Current output path |
| --- | --- |
| Offline Bronze | Iceberg tables in MinIO, stored as table data files under `s3://iceberg/warehouse/bronze` |
| Streaming source | PostgreSQL `public.streaming_events`, captured by Debezium into Kafka |
| Streaming JSONL helper | partitioned JSONL files through `write_streaming_events_jsonl` |
| Feature preview | optional CSV files from `preview_feature_tables.py --output-dir` |

## Reproduce The Checks

Preview reference skew:

```bash
uv run python -m ecommerce_data_generator.preview_reference_tables --profile dev
```

Preview transaction quality:

```bash
uv run python -m ecommerce_data_generator.preview_transaction_tables --profile dev
```

Preview streaming events:

```bash
uv run python -m ecommerce_data_generator.preview_streaming_events --profile dev --minutes 5
```

Preview feature tables:

```bash
uv run python -m ecommerce_data_generator.preview_feature_tables --profile dev --stream-minutes 90
```

This preview uses the streaming iterator, which sleeps one second per generated
minute to mimic live event flow.

Export offline Bronze tables to the local Iceberg warehouse:

```bash
just bronze-offline dev
```

Run continuous streaming generation into PostgreSQL:

```bash
just generate dev 10 10
```

## Quality Summary

The generator satisfies the required data quality scenarios:

- Skewed offline distributions are present for HCMC orders and electronics
  products.
- Customer, product, order, payment, and row identifiers are high-cardinality and
  deterministic.
- Schema evolution is present through nullable `shipping_method` and
  `coupon_code` on older orders.
- Offline duplicate business keys are injected into `order_items`.
- Streaming bursts, late arrivals, and duplicate events are injected.
- Offline, streaming, and unified customer feature definitions are implemented.

The `dev` profile is best for quick validation. The `full` profile is best for
checking that quality ratios converge at the intended scale.
