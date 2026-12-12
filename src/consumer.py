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

from metrics import Metrics
from processor import Processor
from recovery import make_on_assign
from scorer import Scorer
from serde import DEFAULT_REGISTRY, AvroCodec, SchemaRegistry, decode_value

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
    metrics = Metrics(args.metrics_port)
    # Avro messages are decoded through the registry (contacted lazily, only when one arrives);
    # JSON messages need no registry. A registry outage raises -> no commit -> no data loss.
    codec = AvroCodec(SchemaRegistry(args.schema_registry)) if args.schema_registry else None
    decode = lambda raw: decode_value(raw, codec)
    consumer = Consumer({
        "bootstrap.servers": args.bootstrap,
        "group.id": args.group,
        "client.id": "fraudstream-scorer-in",
        "auto.offset.reset": "earliest",
        "enable.auto.commit": False,
    })
    consumer.subscribe(
        [args.topic],
        on_assign=make_on_assign(args.topic, proc, args.recovery_events, args.bootstrap, decode=decode),
    )

    total = 0
    lat_ms: list[float] = []             # every message (includes any backlog at start-up)
    lat_live: list[float] = []           # only messages CREATED after the consumer was ready
    live_from_ms = None
    t_poll = t_proc = t_out = 0.0        # seconds spent per stage, non-empty batches only
    batches = 0
    started = last_print = last_msg = time.time()
    try:
        while True:
            t_a = time.time()
            msgs = consumer.consume(num_messages=args.batch, timeout=args.poll_timeout)
            if not msgs:
                metrics.update_lag(consumer)             # keep the lag gauge fresh while idle too
                if args.exit_after_idle and time.time() - last_msg > args.exit_after_idle:
                    break
                continue
            last_msg = time.time()
            t_poll += last_msg - t_a
            batches += 1
            if live_from_ms is None:
                live_from_ms = last_msg * 1000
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
                    batch.append((m, label, decode(m.value())))
                except (ValueError, TypeError):
                    reason = "undecodable_avro" if (m.value() or b"")[:1] == b"\x00" else "invalid_json"
                    proc.counts["dlq"] += 1
                    proc.counts[f"dlq:{reason}"] += 1
                    metrics.dlq_reason(reason)
                    raw = (m.value() or b"")
                    original = raw.hex() if reason == "undecodable_avro" else raw.decode("utf-8", "replace")
                    body = {"reason": reason, "original": original}
                    sink.send(args.dlq_topic, m.key(), json.dumps(body).encode(), label)
                    total += 1

            t_b = time.time()
            outs = proc.handle_batch([b[2] for b in batch])
            now_ms = time.time() * 1000
            t_proc += time.time() - t_b
            t_c = time.time()
            for (m, label, _), out in zip(batch, outs):
                created_ms = m.timestamp()[1]
                lat_ms.append(now_ms - created_ms)
                metrics.decision_latency((now_ms - created_ms) / 1000)
                metrics.outcome(out.kind, out.reasons)
                if created_ms >= live_from_ms:
                    lat_live.append(now_ms - created_ms)
                if out.kind == "alert":
                    sink.send(args.alerts_topic, m.key(), json.dumps(out.record).encode(), label)
                elif out.kind == "dlq":
                    sink.send(args.dlq_topic, m.key(), json.dumps(out.record).encode(), label)
                total += 1

            sink.flush()
            consumer.commit(asynchronous=False)
            t_out += time.time() - t_c
            metrics.batch_stages(last_msg - t_a, t_c - t_b, time.time() - t_c)
            metrics.update_lag(consumer)

            if time.time() - last_print > 5:
                rate = total / max(time.time() - started, 1e-9)
                print(f"processed {total:,}  {rate:,.0f} msg/s  {dict(proc.counts)}")
                last_print = time.time()
    except KeyboardInterrupt:
        pass
    finally:
        consumer.close()
        for name, xs in (("all messages", lat_ms), ("live only (created after consumer was ready)", lat_live)):
            if xs:
                s = sorted(xs)
                q = lambda f: s[min(int(f * len(s)), len(s) - 1)]
                print(f"decision latency ms, {name}, n={len(s):,} (input timestamp -> decision): "
                      f"p50 {q(.5):.0f}  p95 {q(.95):.0f}  p99 {q(.99):.0f}  max {s[-1]:.0f}")
        if batches:
            print(f"per batch ({batches:,} batches, avg {total / batches:,.0f} msgs): "
                  f"poll {t_poll / batches * 1000:.0f} ms  process {t_proc / batches * 1000:.0f} ms  "
                  f"output(flush+commit) {t_out / batches * 1000:.0f} ms")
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
    ap.add_argument("--poll-timeout", type=float, default=0.05,
                    help="max wait per consume(); lower = lower latency at low rates")
    ap.add_argument("--exit-after-idle", type=float, default=0,
                    help="exit after N idle seconds (0 = run forever)")
    ap.add_argument("--schema-registry", default=DEFAULT_REGISTRY,
                    help="Schema Registry URL, used only when an Avro message arrives ('' = JSON only)")
    ap.add_argument("--metrics-port", type=int, default=0,
                    help="expose Prometheus metrics on this port (0 = off)")
    ap.add_argument("--recovery-events", type=int, default=10000,
                    help="on (re)assignment, replay up to N already-processed events per "
                         "partition to rebuild velocity/dedup state (0 = cold start)")
    run(ap.parse_args())