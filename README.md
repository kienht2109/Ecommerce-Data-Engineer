# Ecommerce-Data

![Ecommerce data system design](assets/data_system_design.png)

`Ecommerce-Data` is a local ecommerce lakehouse project that combines synthetic
data generation, PostgreSQL CDC, Kafka, Flink, Spark, Apache Iceberg, MinIO, and
DataHub. It is designed as a full data engineering practice system: generate raw
offline and streaming ecommerce data, move it into Bronze tables, clean it into
Silver staging tables, and publish Gold warehouse tables plus customer feature
tables for analytics and machine learning.

The project runs locally with Docker Compose and Python tooling. The lakehouse is
stored in MinIO as Iceberg tables and is shared by both Spark batch jobs and
Flink streaming jobs through the same Iceberg REST catalog.

## What This Project Builds

The system has two data paths that meet in one Iceberg warehouse:

- Offline path: generated reference and transaction tables are written to
  Iceberg Bronze tables, cleaned with Spark into Silver tables, then transformed
  with Spark into Gold dimensions, facts, OBTs, and batch feature tables.
- Streaming path: generated clickstream events are inserted into PostgreSQL,
  captured by Debezium CDC, published to Kafka, landed by Flink into a raw
  Bronze Iceberg table, cleaned by Flink into Silver, then aggregated by Flink
  into rolling Gold streaming features.

![Lakehouse layers in MinIO](assets/data_layers.png)

## Local Services

The local stack is defined in
`src/ecommerce_data_processing/docker-compose.yaml`.

| Service | Role | URL or port |
| --- | --- | --- |
| PostgreSQL | Source table for generated streaming events | `localhost:5432` |
| Kafka | Event bus for Debezium CDC records | `localhost:9092` |
| Debezium Connect | PostgreSQL CDC connector runtime | `http://localhost:8083` |
| Schema Registry | Kafka schema service | `http://localhost:8081` |
| Redpanda Console | Kafka, topic, and connector UI | `http://localhost:8088` |
| MinIO | S3-compatible storage for Iceberg data files | `http://localhost:9001` |
| Iceberg REST Catalog | Shared Spark/Flink/PyIceberg catalog | `http://localhost:8181` |
| Flink JobManager | Dashboard for streaming jobs | `http://localhost:8881` |

Default local credentials:

| System | Username | Password |
| --- | --- | --- |
| PostgreSQL | `postgres` | `postgres` |
| MinIO | `minioadmin` | `minioadmin` |

## Data Layers

### Bronze

Bronze keeps the raw source shape and ingestion metadata.

Offline Bronze tables are generated from synthetic ecommerce reference and
transaction data:

- `lakehouse.bronze.raw_customers`
- `lakehouse.bronze.raw_products`
- `lakehouse.bronze.raw_orders`
- `lakehouse.bronze.raw_order_items`
- `lakehouse.bronze.raw_payments`

Streaming Bronze is populated continuously by Flink from Kafka:

- `lakehouse.bronze.raw_streaming_events`

The streaming Bronze table stores raw Debezium key/value payloads together with
Kafka topic, partition, offset, Kafka timestamp, and ingestion timestamp.

![Bronze tables in MinIO](assets/bronze_layer_data.png)

### Silver

Silver is the cleaned staging layer. It standardizes string casing, casts dates
and numeric fields, removes invalid keys, deduplicates records, and adds
processing timestamps.

Offline Silver tables are built by Spark:

- `lakehouse.silver.stg_customers`
- `lakehouse.silver.stg_products`
- `lakehouse.silver.stg_orders`
- `lakehouse.silver.stg_order_items`
- `lakehouse.silver.stg_payments`

Streaming Silver is built by Flink:

- `lakehouse.silver.stg_streaming_events`

The streaming Silver job parses Debezium payloads, ignores deletes, deduplicates
by `event_id`, keeps Kafka lineage columns, and writes an upsert Iceberg table.

![Silver tables in MinIO](assets/silver_layer_data.png)

### Gold

Gold is the analytics and feature layer under `lakehouse.gold_ecommerce`.

Spark builds warehouse tables and offline features:

- Dimensions: `dim_customer`, `dim_product`, `dim_date`,
  `dim_payment_method`, `dim_order_status`
- Facts: `fact_order`, `fact_order_item`, `fact_payment_attempt`
- Analytics table: `obt_order_performance`
- Batch features: `feat_customer_90d`
- Unified features: `feat_customer_unified`
- Controls: `pipeline_run_metadata`, `data_quality_results`

Flink builds streaming features:

- `feat_stream_60m`

`feat_stream_60m` produces rolling customer behavior features such as recent
views, recent add-to-cart activity, and cart-to-purchase ratio.

![Gold tables in MinIO](assets/gold_layer_data.png)

## Pipeline Flow

1. Start the infrastructure with Docker Compose.
2. Register the Debezium PostgreSQL connector.
3. Submit the Bronze Flink job that reads Kafka CDC records into Iceberg.
4. Generate streaming events into PostgreSQL.
5. Optionally generate offline Bronze tables into Iceberg.
6. Run Spark Silver for offline reference and transaction tables.
7. Submit Flink Silver for streaming events.
8. Run Spark Gold for dimensions, facts, OBTs, controls, and offline features.
9. Submit Flink Gold streaming features.
10. Optionally publish planned lineage to DataHub.

![Flink streaming jobs](assets/flink_jobs.png)

## Requirements

- Docker with Docker Compose
- `uv`
- `just`
- Python `>=3.14`, as declared in `pyproject.toml`

## Important Commands

Only the main commands needed to install, run, inspect, and stop the project are
listed here. Run `just` to see every available recipe.

### Install

```bash
just install
```

Installs Python dependencies from `pyproject.toml` and `uv.lock`.

### Start The Core Stack

```bash
just deploy
```

Builds and starts the Docker services, waits for them to become reachable,
registers the Debezium connector, and submits the continuous Bronze streaming
job.

### Run Streaming Data

```bash
just generate
```

Streams generated events continuously into PostgreSQL with the `dev` profile.
Stop it with `Ctrl+C`.

For a bounded run:

```bash
just generate dev 10 10
```

This generates 10 simulated minutes with a PostgreSQL batch size of 10.

### Run Offline Bronze

```bash
just bronze-offline dev
```

Generates offline ecommerce source tables and writes them into Bronze Iceberg
tables.

### Run Silver

```bash
just silver-offline dev
just silver-streaming
```

`silver-offline` runs the Spark batch cleaning job for offline tables.
`silver-streaming` submits the continuous Flink cleaning job for CDC events.

### Run Gold

```bash
just gold-offline dev
just gold-stream-features
```

`gold-offline` builds Gold dimensions, facts, OBTs, data-quality controls, run
metadata, and batch feature tables. `gold-stream-features` submits the continuous
Flink feature job for rolling customer behavior features.

### Inspect The Pipeline

```bash
just ps
just connector-status
just topics
just consume
just inspect-bronze
just inspect-silver-streaming
just jobs
```

These commands check service status, Debezium connector status, Kafka topics and
messages, Iceberg Bronze/Silver samples, and running Flink jobs.

### Publish Lineage

```bash
just datahub-up
just publish-lineage
```

Starts DataHub and publishes planned Bronze to Silver to Gold lineage metadata.

### Stop Or Reset

```bash
just down
```

Stops services while keeping Docker volumes.

```bash
just clean
```

Stops services and removes Docker volumes.

```bash
just reset-data
```

Stops services, removes Docker volumes, and deletes the local Kafka bind-mounted
data directory after confirmation.

## Suggested End-To-End Run

For a complete local run, use this order:

```bash
just install
just deploy
just generate dev 10 10
just bronze-offline dev
just silver-offline dev
just silver-streaming
just gold-offline dev
just gold-stream-features
```

Then check the outputs:

```bash
just inspect-bronze
just inspect-silver-streaming
just jobs
```

Open the main UIs:

- MinIO: `http://localhost:9001`
- Flink: `http://localhost:8881`
- Redpanda Console: `http://localhost:8088`
- DataHub: `http://localhost:8080`

## Generator Profiles

Profiles live in `src/ecommerce_data_generator/config.yaml`.

| Profile | Purpose | Scale |
| --- | --- | --- |
| `dev` | Fast local testing | 100 customers, 50 products, 7 history days |
| `full` | Larger synthetic workload | 120,000 customers, 45,000 products, 180 history days |

Both profiles include ecommerce-specific behavior such as category and city skew,
duplicate records, burst windows, late streaming arrivals, and streaming
duplicates.

## Project Layout

```text
assets/                                  README diagrams and screenshots
src/ecommerce_data_generator/             Synthetic offline and streaming data
src/ecommerce_data_processing/docker-compose.yaml
src/ecommerce_data_processing/flink/      Bronze, Silver, and Gold Flink jobs
src/ecommerce_data_processing/spark/      Silver and Gold Spark jobs
src/ecommerce_data_processing/lineage.py  DataHub lineage publisher
Justfile                                  Local command entrypoint
pyproject.toml                            Python dependencies and package config
```

## Notes

- The first `just deploy` can take time because Docker builds the Spark and
  PyFlink images and downloads connector dependencies.
- Flink jobs are continuous. Use `just jobs` to find running jobs and
  `just cancel <job_id>` if you need to stop one.
- Kafka data is bind-mounted at `src/ecommerce_data_processing/data`; use
  `just reset-data` when you need a fully clean local Kafka state.
- Iceberg data is stored in MinIO bucket `iceberg` under
  `s3://iceberg/warehouse`.
