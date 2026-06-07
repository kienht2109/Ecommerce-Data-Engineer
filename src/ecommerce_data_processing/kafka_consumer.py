from __future__ import annotations

import json
import sys
from confluent_kafka import Consumer, Producer

from .constant import KAFKA_BOOTSTRAP_SERVERS, KAFKA_TOPIC, DLQ_TOPIC


consumer = Consumer({
    "bootstrap.servers": KAFKA_BOOTSTRAP_SERVERS,
    "group.id": "cdc-consumer-group",
    "auto.offset.reset": "earliest",
    "enable.auto.commit": False,
})
consumer.subscribe([KAFKA_TOPIC])

dlq_producer = Producer({"bootstrap.servers": KAFKA_BOOTSTRAP_SERVERS})

try:
    while True:
        msg = consumer.poll(timeout=1.0)
        if msg is None:
            continue
        if msg.error():
            print(f"Consumer error: {msg.error()}")
            continue
        # Debezium tombstone message after DELETE
        if msg.value() is None:
            print(f"raw: {msg.key()}")
            key = msg.key().hex() if msg.key() else None
            print(f"[TOMBSTONE] key={key}")
            continue
        try:
            event = json.loads(msg.value())

            # Debezium wraps the change inside a "payload" key
            payload = event.get("payload", event)   # handle both wrapped and unwrapped

            op     = payload.get("op")              # c=create, u=update, d=delete, r=read(snapshot)
            before = payload.get("before")          # row state BEFORE the change (None for inserts)
            after  = payload.get("after")           # row state AFTER  the change (None for deletes)

            if op == "c":
                print(f"[INSERT]   {after}")
            elif op == "u":
                print(f"[UPDATE]   before={before}  after={after}")
            elif op == "d":
                print(f"[DELETE]   {before}")
            elif op == "r":
                print(f"[SNAPSHOT] {after}")
            else:
                print(f"[UNKNOWN op={op}] {payload}")

        except Exception as e:
            print(f"Failed at offset {msg.offset()}: {e} — sending to DLQ", file=sys.stderr)
            dlq_producer.produce(DLQ_TOPIC, value=msg.value())
            dlq_producer.flush()

finally:
    print("Connection Closed")
    consumer.close()
    dlq_producer.flush()