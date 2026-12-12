"""
producer.py
===========
Replays the enhanced PaySim file into Kafka.

    python src/producer.py --data ..\\fraud-sentinel\\data\\enhanced\\enhanced_final.csv --limit 50000
    python src/producer.py --data ... --hour-seconds 0.5     # 1 PaySim hour = 0.5 s of wall time
    python src/producer.py --data ... --rate 2000 --limit 60000   # steady 2000 msg/s (failure drills)

Durability settings (the interview answers):
  acks=all + enable.idempotence=true : a write is acknowledged only after min.insync.replicas
      (=2) brokers have it, and retries cannot create duplicates or reorder inside a partition.
  partitioner=murmur2_random : same key->partition mapping as the Java client, so Kafka
      Streams / Java consumers agree with this producer (librdkafka's default is CRC32).
Corrupted rows are sent as they are: rejecting them is the consumer's job (dead-letter topic).
"""
from __future__ import annotations

import argparse
import json
import sys
import time

import pandas as pd
from confluent_kafka import KafkaException, Producer

from events import to_message
from serde import DEFAULT_REGISTRY, AvroCodec, SchemaRegistry

DEFAULT_BOOTSTRAP = "localhost:29092,localhost:39092,localhost:49092"


def producer_config(bootstrap: str = DEFAULT_BOOTSTRAP) -> dict:
    return {
        "bootstrap.servers": bootstrap,
        "client.id": "fraudstream-replayer",
        "acks": "all",
        "enable.idempotence": True,
        "partitioner": "murmur2_random",
        "compression.type": "lz4",
        "linger.ms": 20,
        "batch.num.messages": 10000,
        "delivery.timeout.ms": 120000,
        "queue.buffering.max.messages": 200000,
    }


class Stats:
    def __init__(self) -> None:
        self.ok = 0
        self.failed = 0
        self.schema_violations = 0
        self.by_partition: dict[int, int] = {}

    def callback(self, err, msg) -> None:
        if err is not None:
            self.failed += 1
            print(f"DELIVERY FAILED: {err}", file=sys.stderr)
        else:
            self.ok += 1
            self.by_partition[msg.partition()] = self.by_partition.get(msg.partition(), 0) + 1


def encode_value(m, codec: AvroCodec | None, stats: "Stats") -> bytes:
    """Avro when a codec is given. A row that breaks the schema contract is sent as its original
    JSON (counted): rejecting bad rows is the consumer's job (DLQ), the decoder accepts both."""
    if codec is None:
        return m.value
    try:
        return codec.encode(json.loads(m.value))
    except (ValueError, TypeError, KeyError):
        stats.schema_violations += 1
        return m.value


def run(data: str, topic: str, bootstrap: str, limit: int | None, hour_seconds: float, skip: int,
        rate: float = 0.0, registry: str | None = None) -> Stats:
    producer = Producer(producer_config(bootstrap))
    codec = AvroCodec(SchemaRegistry(registry)) if registry else None
    stats = Stats()
    sent = 0
    last_step = None
    t0 = time.time()

    for chunk in pd.read_csv(data, chunksize=50_000, skiprows=range(1, skip + 1) if skip else None):
        for record in chunk.to_dict("records"):
            if limit is not None and sent >= limit:
                break
            step = record.get("step")
            if hour_seconds > 0 and last_step is not None and step == step and step > last_step:
                producer.flush()                              # everything of the previous hour is out
                time.sleep(hour_seconds * (step - last_step))
            if step == step:
                last_step = step
            m = to_message(record)
            while True:
                try:
                    producer.produce(topic, key=m.key, value=encode_value(m, codec, stats), headers=m.headers,
                                     on_delivery=stats.callback)
                    break
                except BufferError:                           # local queue full -> let it drain
                    producer.poll(0.5)
            producer.poll(0)
            sent += 1
            if rate > 0:                                      # steady msgs/second (for failure drills)
                ahead = sent / rate - (time.time() - t0)
                if ahead > 0:
                    time.sleep(ahead)
            if sent % 20000 == 0:
                print(f"queued {sent:,}  delivered {stats.ok:,}  failed {stats.failed}  "
                      f"{sent / (time.time() - t0):,.0f} msg/s", flush=True)
        if limit is not None and sent >= limit:
            break

    remaining = producer.flush(60)
    if remaining:
        raise KafkaException(f"{remaining} messages were not delivered")
    return stats


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--data", required=True)
    ap.add_argument("--topic", default="transactions")
    ap.add_argument("--bootstrap", default=DEFAULT_BOOTSTRAP)
    ap.add_argument("--limit", type=int, default=None)
    ap.add_argument("--skip", type=int, default=0)
    ap.add_argument("--hour-seconds", type=float, default=0.0, help="0 = no pacing by PaySim hour")
    ap.add_argument("--schema-registry", default=None,
                    help="e.g. http://localhost:8081 -> send Avro (schema registered, BACKWARD "
                         "compatibility); omit for JSON")
    ap.add_argument("--rate", type=float, default=0.0, help="messages per second, 0 = full speed")
    a = ap.parse_args()
    s = run(a.data, a.topic, a.bootstrap, a.limit, a.hour_seconds, a.skip, a.rate, a.schema_registry)
    print(f"done: delivered {s.ok:,}, failed {s.failed}"
          + (f", schema violations sent as JSON {s.schema_violations}" if a.schema_registry else ""))
    print("per partition:", dict(sorted(s.by_partition.items())))


if __name__ == "__main__":
    main()