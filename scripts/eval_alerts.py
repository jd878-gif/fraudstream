"""
eval_alerts.py
Reads transactions, fraud-alerts and transactions.dlq from Kafka and reports, using the
"label" header (which the scoring path never reads):
  * input size and fraud count
  * DLQ breakdown by reason, and how much fraud was lost to the DLQ
  * alert precision overall and per alert source (ml_score / velocity / both)
  * recall = fraud alerted / fraud in input
"""
from __future__ import annotations

import argparse
import json
import time
import uuid
from collections import Counter

from confluent_kafka import OFFSET_BEGINNING, Consumer, TopicPartition

DEFAULT_BOOTSTRAP = "localhost:29092,localhost:39092,localhost:49092"


def is_fraud(label) -> bool:
    return label in ("1", "1.0")


def read_all(bootstrap: str, topic: str, idle_timeout: float = 15.0):
    c = Consumer({
        "bootstrap.servers": bootstrap,
        "group.id": f"eval-{uuid.uuid4()}",
        "enable.auto.commit": False,
        "auto.offset.reset": "earliest",
    })
    parts = c.list_topics(topic, timeout=10).topics[topic].partitions
    todo = 0
    for p in parts:
        lo, hi = c.get_watermark_offsets(TopicPartition(topic, p), timeout=10)
        todo += hi - lo
    c.assign([TopicPartition(topic, p, OFFSET_BEGINNING) for p in parts])
    got, last = 0, time.time()
    try:
        while got < todo:
            m = c.poll(1.0)
            if m is None:
                if time.time() - last > idle_timeout:
                    print(f"warning: {topic}: read {got} of {todo} before idle timeout")
                    break
                continue
            if m.error():
                continue
            last = time.time()
            got += 1
            label = None
            for k, v in (m.headers() or []):
                if k == "label" and v is not None:
                    label = v.decode()
            yield m.value(), label
    finally:
        c.close()


def source_of(reasons: list[str]) -> str:
    kinds = sorted({"velocity" if r.startswith("velocity") else r for r in reasons})
    return "+".join(kinds)


def main(a) -> None:
    n = fraud_in = 0
    for _, lab in read_all(a.bootstrap, a.topic):
        n += 1
        fraud_in += is_fraud(lab)

    dlq_n, dlq_fraud = Counter(), Counter()
    for val, lab in read_all(a.bootstrap, a.dlq_topic):
        r = json.loads(val)["reason"]
        dlq_n[r] += 1
        dlq_fraud[r] += is_fraud(lab)

    al_n, al_fraud = Counter(), Counter()
    for val, lab in read_all(a.bootstrap, a.alerts_topic):
        src = source_of(json.loads(val)["reasons"])
        al_n[src] += 1
        al_fraud[src] += is_fraud(lab)

    print(f"\ninput: {n:,} events, {fraud_in:,} fraud ({fraud_in / max(n, 1):.3%})")

    print(f"\nDLQ: {sum(dlq_n.values()):,} events, {sum(dlq_fraud.values()):,} of them fraud")
    for r, k in dlq_n.most_common():
        print(f"  {r:<22}{k:>7,}   fraud: {dlq_fraud[r]:,}")

    tot_a, tot_f = sum(al_n.values()), sum(al_fraud.values())
    print(f"\nalerts: {tot_a:,}   true fraud: {tot_f:,}   precision: {tot_f / max(tot_a, 1):.3f}")
    for s, k in al_n.most_common():
        print(f"  {s:<22}{k:>7,}   precision: {al_fraud[s] / k:.3f}")

    print(f"\nrecall (fraud alerted / fraud in input): {tot_f / max(fraud_in, 1):.3f}")
    print(f"fraud missed: {fraud_in - tot_f:,}  (of which lost to DLQ: {sum(dlq_fraud.values()):,})")


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--bootstrap", default=DEFAULT_BOOTSTRAP)
    ap.add_argument("--topic", default="transactions")
    ap.add_argument("--alerts-topic", default="fraud-alerts")
    ap.add_argument("--dlq-topic", default="transactions.dlq")
    main(ap.parse_args())