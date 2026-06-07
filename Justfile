set dotenv-load := true
set shell := ["bash", "-euo", "pipefail", "-c"]

export PYTHONDONTWRITEBYTECODE := "1"
export POSTGRES_HOST := "localhost"
export POSTGRES_PORT := "5432"
export POSTGRES_DB := "ecommerce_db"
export POSTGRES_USER := "postgres"
export POSTGRES_PASSWORD := "postgres"
export POSTGRES_STREAMING_EVENTS_TABLE := "public.streaming_events"
export ICEBERG_CATALOG_NAME := "lakehouse"
export ICEBERG_CATALOG_URI := "http://localhost:8181"
export ICEBERG_WAREHOUSE := "s3://iceberg/warehouse"
export S3_ENDPOINT := "http://localhost:9000"
export AWS_ACCESS_KEY_ID := "minioadmin"
export AWS_SECRET_ACCESS_KEY := "minioadmin"
export AWS_REGION := "us-east-1"
export DATAHUB_GMS_URL := "http://localhost:8080"
export DATAHUB_ENV := "DEV"

compose_project_dir := "src/ecommerce_data_processing"
compose_file := "src/ecommerce_data_processing/docker-compose.yaml"
connect_url := "http://localhost:8083"
connector_name := "postgres-connector"

[group('Help')]
default:
    @just --list

[group('Python')]
install:
    uv sync --all-packages

[group('Python')]
upgrade:
    uv lock --upgrade

[group('Docker')]
up *SERVICES:
    docker compose --project-directory {{compose_project_dir}} --file {{compose_file}} up --detach --build --remove-orphans {{SERVICES}}

[group('Docker')]
down:
    docker compose --project-directory {{compose_project_dir}} --file {{compose_file}} down --remove-orphans

[group('Docker')]
clean:
    docker compose --project-directory {{compose_project_dir}} --file {{compose_file}} down --volumes --remove-orphans

[group('Docker')]
reset-data:
    #!/usr/bin/env bash
    read -r -p "Delete Docker volumes and Kafka bind-mount data? [y/N] " answer
    if [[ "${answer}" != "y" && "${answer}" != "Y" ]]; then
        echo "Reset cancelled."
        exit 0
    fi
    docker compose --project-directory {{compose_project_dir}} --file {{compose_file}} down --volumes --remove-orphans
    rm -rf {{compose_project_dir}}/data

[group('Docker')]
ps:
    docker compose --project-directory {{compose_project_dir}} --file {{compose_file}} ps

[group('Docker')]
logs service:
    docker compose --project-directory {{compose_project_dir}} --file {{compose_file}} logs --follow {{service}}

[group('Docker')]
docker *ARGS:
    docker compose --project-directory {{compose_project_dir}} --file {{compose_file}} {{ARGS}}

[group('DataHub')]
datahub-up:
    uv run datahub docker quickstart

[group('DataHub')]
datahub-down:
    uv run datahub docker quickstart --stop

[group('DataHub')]
datahub-check:
    uv run python -m ecommerce_data_processing.lineage --check

[group('DataHub')]
publish-lineage output="data/reports/datahub_lineage_summary.json":
    uv run python -m ecommerce_data_processing.lineage --publish --output "{{output}}"

[group('Deployment')]
wait:
    #!/usr/bin/env bash
    echo "Waiting for PostgreSQL..."
    until docker compose --project-directory {{compose_project_dir}} --file {{compose_file}} exec -T postgres pg_isready -U postgres >/dev/null 2>&1; do
        sleep 2
    done

    echo "Waiting for Kafka Connect..."
    until curl --fail --silent {{connect_url}}/ >/dev/null; do
        sleep 2
    done

    echo "Waiting for Schema Registry..."
    until curl --fail --silent http://localhost:8081/ >/dev/null; do
        sleep 2
    done

    echo "Waiting for Flink JobManager..."
    until curl --fail --silent http://localhost:8881/ >/dev/null; do
        sleep 2
    done

    echo "Waiting for MinIO..."
    until curl --fail --silent http://localhost:9000/minio/health/live >/dev/null; do
        sleep 2
    done

    echo "Waiting for Iceberg REST catalog..."
    until curl --fail --silent http://localhost:8181/v1/config >/dev/null; do
        sleep 2
    done

    echo "All deployment services are reachable."

[group('Deployment')]
connector-up:
    #!/usr/bin/env bash
    if curl --fail --silent {{connect_url}}/connectors/{{connector_name}} >/dev/null; then
        echo "Replacing existing {{connector_name}} connector..."
        curl --fail --silent --show-error -X DELETE {{connect_url}}/connectors/{{connector_name}} >/dev/null
        sleep 3
    fi

    curl --fail --silent --show-error \
        -X POST {{connect_url}}/connectors \
        -H "Content-Type: application/json" \
        --data @{{compose_project_dir}}/connector-config.json
    echo

[group('Deployment')]
connector-status:
    curl --fail --silent --show-error {{connect_url}}/connectors/{{connector_name}}/status
    @echo

[group('Deployment')]
connector-down:
    curl --fail --silent --show-error -X DELETE {{connect_url}}/connectors/{{connector_name}}
    @echo

[group('Deployment')]
bronze:
    docker compose --project-directory {{compose_project_dir}} --file {{compose_file}} exec -T jobmanager flink run -d -py /opt/flink/workspace/bronze_raw_streaming_events.py

[group('Deployment')]
silver-streaming:
    docker compose --project-directory {{compose_project_dir}} --file {{compose_file}} exec -T jobmanager flink run -d -py /opt/flink/workspace/silver_streaming_events.py

[group('Deployment')]
gold-stream-features:
    docker compose --project-directory {{compose_project_dir}} --file {{compose_file}} exec -T jobmanager flink run -d -py /opt/flink/workspace/gold_stream_features.py

[group('Deployment')]
deploy:
    just up
    just wait
    just connector-up
    just bronze
    @echo "Deployment is running. Start event generation with: just generate"

[group('Data generator')]
bronze-offline profile="dev":
    uv run python -m ecommerce_data_generator.export_offline_to_minio --profile "{{profile}}"

[group('Data generator')]
generate profile="dev" max_minutes="" batch_size="10":
    #!/usr/bin/env bash
    args=(--profile "{{profile}}" --batch-size "{{batch_size}}")
    if [[ -n "{{max_minutes}}" ]]; then
        args+=(--max-minutes "{{max_minutes}}")
    fi
    uv run python -m ecommerce_data_generator.data_generator "${args[@]}"

[group('Data generator')]
run profile="dev" max_minutes="" batch_size="10":
    just deploy
    just generate "{{profile}}" "{{max_minutes}}" "{{batch_size}}"

[group('Data generator')]
demo profile="dev" minutes="5" batch_size="10":
    just run "{{profile}}" "{{minutes}}" "{{batch_size}}"

[group('Inspection')]
topics:
    docker compose --project-directory {{compose_project_dir}} --file {{compose_file}} exec -T kafka kafka-topics --bootstrap-server kafka:19092 --list

[group('Inspection')]
consume topic="dbserver1.public.streaming_events" max_messages="10":
    docker compose --project-directory {{compose_project_dir}} --file {{compose_file}} exec -T kafka kafka-console-consumer --bootstrap-server kafka:19092 --topic {{topic}} --from-beginning --max-messages {{max_messages}}

[group('Inspection')]
consumer:
    uv run python -m ecommerce_data_processing.kafka_consumer

[group('Inspection')]
inspect-raw sample_size="5":
    docker compose --project-directory {{compose_project_dir}} --file {{compose_file}} exec -T -e SAMPLE_SIZE={{sample_size}} jobmanager flink run -py /opt/flink/workspace/inspect_raw_kafka.py

[group('Inspection')]
inspect-bronze sample_size="5":
    docker compose --project-directory {{compose_project_dir}} --file {{compose_file}} exec -T -e SAMPLE_SIZE={{sample_size}} jobmanager flink run -py /opt/flink/workspace/inspect_bronze.py

[group('Inspection')]
inspect-bronze-offline table sample_size="5":
    uv run python -m ecommerce_data_generator.inspect_offline_bronze {{table}} {{sample_size}}

[group('Inspection')]
inspect-silver-streaming sample_size="5":
    docker compose --project-directory {{compose_project_dir}} --file {{compose_file}} exec -T -e SAMPLE_SIZE={{sample_size}} jobmanager flink run -py /opt/flink/workspace/inspect_silver_streaming.py

[group('Flink')]
jobs:
    docker compose --project-directory {{compose_project_dir}} --file {{compose_file}} exec -T jobmanager flink list

[group('Flink')]
cancel job_id:
    docker compose --project-directory {{compose_project_dir}} --file {{compose_file}} exec -T jobmanager flink cancel {{job_id}}

[group('Spark')]
spark-shell:
    docker compose --project-directory {{compose_project_dir}} --file {{compose_file}} run --rm --service-ports spark /opt/spark/bin/spark-shell

[group('Spark')]
spark-sql:
    docker compose --project-directory {{compose_project_dir}} --file {{compose_file}} run --rm --service-ports spark /opt/spark/bin/spark-sql

[group('Spark')]
silver-offline profile="dev":
    docker compose --project-directory {{compose_project_dir}} --file {{compose_file}} run --rm spark /opt/spark/bin/spark-submit /opt/spark/workspace/silver_offline_tables.py --profile "{{profile}}"

[group('Spark')]
gold-offline profile="dev" backfill_days="1":
    docker compose --project-directory {{compose_project_dir}} --file {{compose_file}} run --rm spark /opt/spark/bin/spark-submit /opt/spark/workspace/gold_offline_tables.py --profile "{{profile}}" --backfill-days "{{backfill_days}}"

[group('Database')]
psql:
    docker compose --project-directory {{compose_project_dir}} --file {{compose_file}} exec postgres psql -U postgres -d ecommerce_db
