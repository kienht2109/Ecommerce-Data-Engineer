from __future__ import annotations

KAFKA_BOOTSTRAP_SERVERS = "localhost:9092"
KAFKA_TOPIC = "dbserver1.public.streaming_events"
DLQ_TOPIC = f"{KAFKA_TOPIC}.dlq"
# SCHEMA_REGISTRY_URL = "http://localhost:8081"