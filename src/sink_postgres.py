"""
sink_postgres.py
================
fraud-alerts + transactions.dlq  ->  Postgres  (what an analyst or case-management tool reads).

Delivery: at-least-once into Kafka, EXACTLY-ONCE EFFECT in Postgres:
  * rows are keyed by event_id (or topic/partition/offset when there is none) with
    INSERT ... ON CONFLICT DO NOTHING, so a replayed batch cannot create a second alert row;
  * the Kafka offset is committed only AFTER the database transaction commits.
  Crash between the two -> the batch is read again -> conflicts are skipped -> same table.

    python src/sink_postgres.py --dsn postgresql://fraud:fraud@localhost:5432/fraudstream
"""
from __future__ import annotations

import argparse
import json
import time

from confluent_kafka import Consumer, KafkaError, KafkaException

DEFAULT_BOOTSTRAP = "localhost:29092,localhost:39092,localhost:49092"
DEFAULT_DSN = "postgresql://fraud:fraud@localhost:5432/fraudstream"

DDL = """
CREATE TABLE IF NOT EXISTS fraud_alerts (
    alert_key     text PRIMARY KEY,
    event_id      text,
    account       text,
    event_time    timestamptz,
    txn_type      text,
    amount        double precision,
    score         double precision,
    velocity_5min integer,
    velocity_1h   integer,
    reasons       text[],
    label         text,              -- ground truth, evaluation only
    ingested_at   timestamptz NOT NULL DEFAULT now()
);
CREATE TABLE IF NOT EXISTS dead_letters (
    dlq_key     text PRIMARY KEY,    -- topic:partition:offset
    reason      text,
    account     text,
    original    jsonb,
    label       text,
    ingested_at timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS fraud_alerts_time_idx ON fraud_alerts (event_time);
CREATE OR REPLACE VIEW alerts_per_hour AS
    SELECT date_trunc('hour', event_time) AS hour,
           count(*) AS alerts,
           count(*) FILTER (WHERE 'ml_score' = ANY(reasons)) AS by_model,
           count(*) FILTER (WHERE EXISTS (SELECT 1 FROM unnest(reasons) r WHERE r LIKE 'velocity%')) AS by_velocity
    FROM fraud_alerts GROUP BY 1 ORDER BY 1;
"""

INSERT_ALERT = """
INSERT INTO fraud_alerts (alert_key, event_id, account, event_time, txn_type, amount, score,
                          velocity_5min, velocity_1h, reasons, label)
VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
ON CONFLICT (alert_key) DO NOTHING
"""
INSERT_DLQ = """
INSERT INTO dead_letters (dlq_key, reason, account, original, label)
VALUES (%s, %s, %s, %s, %s)
ON CONFLICT (dlq_key) DO NOTHING
"""


def _label(msg):
    for k, v in (msg.headers() or []):
        if k == "label":
            return v.decode()
    return None


def alert_row(topic: str, partition: int, offset: int, key, value: bytes, label):
    r = json.loads(value)
    event_id = r.get("event_id")
    alert_key = str(event_id) if event_id is not None else f"{topic}:{partition}:{offset}"
    return (alert_key, None if event_id is None else str(event_id), r.get("nameOrig"),
            r.get("event_time"), r.get("type"), r.get("amount"), r.get("score"),
            r.get("velocity_5min"), r.get("velocity_1h"), list(r.get("reasons") or []), label)


def dlq_row(topic: str, partition: int, offset: int, key, value: bytes, label):
    try:
        body = json.loads(value)
    except ValueError:
        body = {"reason": "unparseable", "original": (value or b"").decode("utf-8", "replace")}
    original = body.get("original")
    account = key.decode() if isinstance(key, bytes) else key
    return (f"{topic}:{partition}:{offset}", body.get("reason"), account,
            json.dumps(original), label)


def write_batch(conn, rows_alerts: list, rows_dlq: list) -> tuple[int, int]:
    """One transaction. Returns (new_alert_rows, new_dlq_rows); skipped duplicates are not counted."""
    new_a = new_d = 0
    with conn.transaction():
        with conn.cursor() as cur:
            for r in rows_alerts:
                cur.execute(INSERT_ALERT, r)
                new_a += cur.rowcount
            for r in rows_dlq:
                cur.execute(INSERT_DLQ, r)
                new_d += cur.rowcount
    return new_a, new_d


def run(args) -> None:
    import psycopg
    conn = psycopg.connect(args.dsn, autocommit=True)
    conn.execute(DDL)
    consumer = Consumer({
        "bootstrap.servers": args.bootstrap, "group.id": args.group,
        "client.id": "fraudstream-pg-sink", "auto.offset.reset": "earliest",
        "enable.auto.commit": False,
    })
    consumer.subscribe([args.alerts_topic, args.dlq_topic])
    seen = new_a = new_d = 0
    last_print = last_msg = time.time()
    try:
        while True:
            msgs = consumer.consume(num_messages=args.batch, timeout=0.5)
            if not msgs:
                if args.exit_after_idle and time.time() - last_msg > args.exit_after_idle:
                    break
                continue
            last_msg = time.time()
            alerts, dead = [], []
            for m in msgs:
                if m.error():
                    if m.error().code() == KafkaError._PARTITION_EOF:
                        continue
                    raise KafkaException(m.error())
                args_ = (m.topic(), m.partition(), m.offset(), m.key(), m.value(), _label(m))
                (alerts if m.topic() == args.alerts_topic else dead).append(
                    alert_row(*args_) if m.topic() == args.alerts_topic else dlq_row(*args_))
            a, d = write_batch(conn, alerts, dead)       # DB commit first ...
            consumer.commit(asynchronous=False)           # ... then the Kafka offset
            seen += len(alerts) + len(dead)
            new_a += a
            new_d += d
            if time.time() - last_print > 5:
                print(f"read {seen:,}  new alerts {new_a:,}  new dead letters {new_d:,}  "
                      f"(duplicates skipped {seen - new_a - new_d:,})", flush=True)
                last_print = time.time()
    except KeyboardInterrupt:
        pass
    finally:
        consumer.close()
        conn.close()
        print(f"done: read {seen:,}, new alerts {new_a:,}, new dead letters {new_d:,}, "
              f"duplicates skipped {seen - new_a - new_d:,}")


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--bootstrap", default=DEFAULT_BOOTSTRAP)
    ap.add_argument("--dsn", default=DEFAULT_DSN)
    ap.add_argument("--alerts-topic", default="fraud-alerts")
    ap.add_argument("--dlq-topic", default="transactions.dlq")
    ap.add_argument("--group", default="fraudstream-pg-sink")
    ap.add_argument("--batch", type=int, default=500)
    ap.add_argument("--exit-after-idle", type=float, default=0)
    run(ap.parse_args())
