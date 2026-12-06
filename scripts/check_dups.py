"""Drill 3 checker: duplicates / loss between a drill run and a clean control run.

Usage (from repo root):
  python scripts\\check_dups.py --a fraud-alerts-d3 --b fraud-alerts-d3c ^
      --dlq-a transactions.dlq-d3 --dlq-b transactions.dlq-d3c

A = run with consumer crash, B = single clean consumer on the same input.
Reports, for alerts: total, distinct event_ids, duplicates, ids missing from A, ids only in A.
For DLQ: message totals (A - B = duplicated DLQ records, negative = loss).
"""
import argparse
import json
import sys
import uuid
from pathlib import Path

from confluent_kafka import Consumer, TopicPartition, OFFSET_BEGINNING

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "src"))


def default_bootstrap():
    from producer import DEFAULT_BOOTSTRAP  # same default the other tools use
    return DEFAULT_BOOTSTRAP


def make_consumer(bootstrap):
    return Consumer({
        "bootstrap.servers": bootstrap,
        "group.id": f"check-{uuid.uuid4().hex[:8]}",
        "enable.auto.commit": False,
        "auto.offset.reset": "earliest",
    })


def partitions_and_counts(c, topic):
    md = c.list_topics(topic, timeout=10)
    parts = sorted(md.topics[topic].partitions)
    total = 0
    for p in parts:
        lo, hi = c.get_watermark_offsets(TopicPartition(topic, p), timeout=10)
        total += hi - lo
    return parts, total


def count_messages(bootstrap, topic):
    c = make_consumer(bootstrap)
    try:
        return partitions_and_counts(c, topic)[1]
    finally:
        c.close()


def read_event_ids(bootstrap, topic):
    c = make_consumer(bootstrap)
    try:
        parts, expected = partitions_and_counts(c, topic)
        c.assign([TopicPartition(topic, p, OFFSET_BEGINNING) for p in parts])
        ids, idle = [], 0
        while len(ids) < expected and idle < 15:
            m = c.poll(1.0)
            if m is None:
                idle += 1
                continue
            if m.error():
                continue
            idle = 0
            ids.append(json.loads(m.value())["event_id"])
        return ids, expected
    finally:
        c.close()


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--bootstrap", default=None)
    ap.add_argument("--a", required=True, help="alerts topic of the drill run")
    ap.add_argument("--b", required=True, help="alerts topic of the clean control run")
    ap.add_argument("--dlq-a")
    ap.add_argument("--dlq-b")
    args = ap.parse_args()
    bs = args.bootstrap or default_bootstrap()

    ids_a, exp_a = read_event_ids(bs, args.a)
    ids_b, exp_b = read_event_ids(bs, args.b)
    sa, sb = set(ids_a), set(ids_b)
    print(f"ALERTS  A({args.a}): total {len(ids_a)}/{exp_a}  distinct {len(sa)}  duplicates {len(ids_a) - len(sa)}")
    print(f"ALERTS  B({args.b}): total {len(ids_b)}/{exp_b}  distinct {len(sb)}  duplicates {len(ids_b) - len(sb)}")
    print(f"missing from A (in B only) : {len(sb - sa)}   <- LOSS if > 0 for ML-score alerts")
    print(f"extra in A (not in B)      : {len(sa - sb)}   <- state-dependent (velocity rule) differences")
    if args.dlq_a and args.dlq_b:
        da, db = count_messages(bs, args.dlq_a), count_messages(bs, args.dlq_b)
        print(f"DLQ     A {da}  B {db}  A-B = {da - db}  (positive = duplicates, negative = loss)")


if __name__ == "__main__":
    main()
