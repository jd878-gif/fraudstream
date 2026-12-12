"""
recovery.py
===========
Rebuild per-account state (velocity windows + seen event_ids) for partitions that
were just assigned to this consumer: after a restart, or when a rebalance hands us
partitions another consumer used to own.

How: for every assigned partition, replay the last `per_partition` events that were
ALREADY processed (offsets below the committed offset) through Processor.prepare().
prepare() runs the exact live path (clean -> dedup -> velocity), so the rebuilt state
is identical to what an uninterrupted consumer would hold. Nothing is scored and
nothing is sent to alerts/DLQ; the replay uses its own throw-away consumer so the
group's offsets are never touched.

Events at or after the committed offset are NOT replayed here: the live loop processes
them normally (this is where at-least-once re-delivery happens).

Limitation: the window is a count of events per partition, not event time. The window
the rules need is 1 hour of event time; the default of 10,000 events per partition
covers about 7 PaySim hours. A real deployment would size this from the event rate.
"""
from __future__ import annotations

import json
import time
import uuid
from collections import Counter

from confluent_kafka import Consumer, TopicPartition


def _replay_consumer(bootstrap: str) -> Consumer:
    return Consumer({
        "bootstrap.servers": bootstrap,
        "group.id": f"fraudstream-recovery-{uuid.uuid4().hex[:8]}",
        "client.id": "fraudstream-recovery",
        "enable.auto.commit": False,
        "auto.offset.reset": "earliest",
    })


def warm_start(topic, committed, proc, per_partition, bootstrap=None,
               consumer=None, idle_timeout: float = 10.0, decode=None) -> dict:
    """Replay already-processed events of the given partitions into proc's state.

    committed: list of TopicPartition whose .offset is the group's committed offset
               (negative / None = nothing committed yet -> nothing to rebuild).
    """
    t0 = time.time()
    decode = decode or json.loads                # default keeps the JSON-only behaviour
    rc = consumer or _replay_consumer(bootstrap)
    stats = {"partitions": 0, "replayed": 0, "skipped": 0, "seconds": 0.0}
    saved_counts = Counter(proc.counts)          # replay must not pollute live counters
    try:
        remaining: dict[int, int] = {}           # partition -> exclusive end offset
        assigns = []
        for tp in committed:
            if tp.offset is None or tp.offset <= 0:
                continue
            lo, hi = rc.get_watermark_offsets(TopicPartition(topic, tp.partition), timeout=10)
            end = min(tp.offset, hi)
            start = max(lo, end - per_partition)
            if end > start:
                remaining[tp.partition] = end
                assigns.append(TopicPartition(topic, tp.partition, start))
        stats["partitions"] = len(assigns)
        if not assigns:
            return stats
        rc.assign(assigns)

        last_progress = time.time()
        while remaining:
            msgs = rc.consume(num_messages=1000, timeout=1.0)
            if not msgs:
                if time.time() - last_progress > idle_timeout:
                    break                         # never block the live consumer forever
                continue
            last_progress = time.time()
            for m in msgs:
                if m.error():
                    continue
                p = m.partition()
                end = remaining.get(p)
                if end is None:
                    continue
                if m.offset() < end:
                    try:
                        proc.prepare(decode(m.value()))
                        stats["replayed"] += 1
                    except Exception:
                        stats["skipped"] += 1
                if m.offset() >= end - 1:
                    remaining.pop(p, None)
                    rc.pause([TopicPartition(topic, p)])
    finally:
        proc.counts.clear()
        proc.counts.update(saved_counts)
        if consumer is None:
            rc.close()
        stats["seconds"] = time.time() - t0
    return stats


def make_on_assign(topic, proc, per_partition, bootstrap, decode=None):
    """Rebalance callback for Consumer.subscribe(on_assign=...)."""
    def on_assign(c, partitions):
        if per_partition > 0:
            try:
                committed = c.committed(partitions, timeout=15)
                s = warm_start(topic, committed, proc, per_partition, bootstrap=bootstrap,
                               decode=decode)
                owned = sorted(tp.partition for tp in partitions)
                print(f"[recovery] assigned {owned}: replayed {s['replayed']:,} events "
                      f"from {s['partitions']} partitions in {s['seconds']:.1f}s "
                      f"(skipped {s['skipped']})")
            except Exception as e:                # recovery is best-effort, never fatal
                print(f"[recovery] warm start failed, continuing cold: {e}")
        c.assign(partitions)
    return on_assign
