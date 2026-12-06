"""
consumer.py
===========
transactions -> [clean, dedup, velocity, batch score, rules] -> fraud-alerts / transactions.dlq
At-least-once: offsets are committed only after every output of the batch is acked.
The "label" header is copied onto outputs for offline evaluation; never read for scoring.
On (re)assignment the per-account state is rebuilt from already-processed events (recovery.py).
"""
from __future__ import annotations

import argparse
import json
import time

from confluent_kafka import Consumer, KafkaError, KafkaException, Producer

from processor import Processor
from recovery import make_on_assign
from scorer import Scorer

DEFAULT_BOOTSTRAP = "localhost:29092,localhost:39092,localhost:49092"


def header_value(msg, name):
    for k, v in (msg.headers() or []):
        if k == name:
            return v
    return None


class Sink:
    def __init__(self, bootstrap: str):
        self.producer = Producer({
            "bootstrap.servers": bootstrap,
            "client.id": "fraudstream-scorer-out",
            "acks": "all",
            "enable.idempotence": True,
            "partitioner": "murmur2_random",
            "compression.type": "lz4",
            "linger.ms": 20,
            "delivery.timeout.ms": 120000,
        })
        self.failed = 0

    def _on_delivery(self, err, _msg):
        if err is not None:
            self.failed += 1
            print(f"delivery failed: {err}")

    def send(self, topic: str, key, value: bytes, label):
        kwargs = {"key": key, "value": value, "on_delivery": self._on_delivery}
        if label is not None:
            kwargs["headers"] = [("label", label)]
        while True:
            try:
                self.producer.produce(topic, **kwargs)
                break
            except BufferError:
                self.producer.poll(0.5)
        self.producer.poll(0)

    def flush(self):
        self.producer.flush()
        if self.failed:
            raise RuntimeError(f"{self.failed} output messages failed; not committing offsets")


def run(args) -> None:
    proc = Processor(Scorer(args.model_dir), velocity_rule=args.velocity_rule)
    sink = Sink(args.bootstrap)
    consumer = Consumer({
        "bootstrap.servers": args.bootstrap,
        "group.id": args.group,
        "client.id": "fraudstream-scorer-in",
        "auto.offset.reset": "earliest",
        "enable.auto.commit": False,
    })
    consumer.subscribe(
        [args.topic],
        on_assign=make_on_assign(args.topic, proc, args.recovery_events, args.bootstrap),
    )

    total = 0
    lat_ms: list[float] = []
    started = last_print = last_msg = time.time()
    try:
        while True:
            msgs = consumer.consume(num_messages=args.batch, timeout=args.poll_timeout)
            if not msgs:
                if args.exit_after_idle and time.time() - last_msg > args.exit_after_idle:
                    break
                continue
            last_msg = time.time()
            if total == 0:
                started = last_print = last_msg

            batch = []                                   # (message, label, payload)
            for m in msgs:
                if m.error():
                    if m.error().code() == KafkaError._PARTITION_EOF:
                        continue
                    raise KafkaException(m.error())
                label = header_value(m, "label")
                try:
                    batch.append((m, label, json.loads(m.value())))
                except (ValueError, TypeError):
                    proc.counts["dlq"] += 1
                    proc.counts["dlq:invalid_json"] += 1
                    raw = (m.value() or b"").decode("utf-8", "replace")
                    body = {"reason": "invalid_json", "original": raw}
                    sink.send(args.dlq_topic, m.key(), json.dumps(body).encode(), label)
                    total += 1

            outs = proc.handle_batch([b[2] for b in batch])
            now_ms = time.time() * 1000
            for (m, label, _), out in zip(batch, outs):
                lat_ms.append(now_ms - m.timestamp()[1])
                if out.kind == "alert":
                    sink.send(args.alerts_topic, m.key(), json.dumps(out.record).encode(), label)
                elif out.kind == "dlq":
                    sink.send(args.dlq_topic, m.key(), json.dumps(out.record).encode(), label)
                total += 1

            sink.flush()
            consumer.commit(asynchronous=False)

            if time.time() - last_print > 5:
                rate = total / max(time.time() - started, 1e-9)
                print(f"processed {total:,}  {rate:,.0f} msg/s  {dict(proc.counts)}")
                last_print = time.time()
    except KeyboardInterrupt:
        pass
    finally:
        consumer.close()
        if lat_ms:
            s = sorted(lat_ms)
            q = lambda f: s[min(int(f * len(s)), len(s) - 1)]
            print(f"decision latency ms (input timestamp -> decision): "
                  f"p50 {q(.5):.0f}  p95 {q(.95):.0f}  p99 {q(.99):.0f}  max {s[-1]:.0f}")
        print(f"done: processed {total:,}  {dict(proc.counts)}")


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--bootstrap", default=DEFAULT_BOOTSTRAP)
    ap.add_argument("--topic", default="transactions")
    ap.add_argument("--alerts-topic", default="fraud-alerts")
    ap.add_argument("--dlq-topic", default="transactions.dlq")
    ap.add_argument("--group", default="fraudstream-scorer")
    ap.add_argument("--model-dir", default="models/v1")
    ap.add_argument("--velocity-rule", type=int, default=5,
                    help="alert if prior events in 5 min >= N (0 disables)")
    ap.add_argument("--batch", type=int, default=500)
    ap.add_argument("--poll-timeout", type=float, default=0.2)
    ap.add_argument("--exit-after-idle", type=float, default=0,
                    help="exit after N idle seconds (0 = run forever)")
    ap.add_argument("--recovery-events", type=int, default=10000,
                    help="on (re)assignment, replay up to N already-processed events per "
                         "partition to rebuild velocity/dedup state (0 = cold start)")
    run(ap.parse_args())