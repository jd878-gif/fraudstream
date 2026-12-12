"""
demo_traffic.py
===============
Live synthetic traffic for the demo (no dataset needed). Four kinds of events:
  normal    PAYMENT / CASH_IN, small amounts, a fresh account each time
  drain     TRANSFER / CASH_OUT that empties the account  -> model alert, label 1
  burst     one account, 7 quick payments                 -> velocity rule alert, label 0
  malformed negative amount / no account / bad timestamp  -> dead-letter queue, label 0

    python scripts/demo_traffic.py --seconds 120 --rate 200                       # Avro, localhost cluster
    python scripts/demo_traffic.py --dry-run --seconds 5 --rate 200               # no Kafka: prints what the pipeline decides
"""
from __future__ import annotations

import argparse
import json
import os
import random
import sys
import time
from collections import Counter
from datetime import datetime, timedelta

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))

BOOT = "localhost:29092,localhost:39092,localhost:49092"
RUN_ID = ""          # set per live run so event_ids never repeat across runs (a repeat is a real duplicate)


def base(i: int, kind: str, now: datetime, account: str, **over) -> dict:
    rec = {
        "event_id": f"DEMO{RUN_ID}-{kind}-{i}", "event_time": now.isoformat(), "arrival_time": now.isoformat(),
        "step": 400 + now.hour, "type": "PAYMENT", "amount": 50.0, "nameOrig": account,
        "oldbalanceOrg": 1000.0, "newbalanceOrig": 950.0, "nameDest": f"M{account}",
        "oldbalanceDest": 0.0, "newbalanceDest": 0.0,
        "geo_anomaly_flag": 0, "new_device_flag": 0, "merchant_risk_score": 0.1,
    }
    rec.update(over)
    return rec


def generate(rng: random.Random, n: int, now: datetime):
    """Yield (record, label, kind) for one tick; `n` is a running counter for unique ids."""
    r = rng.random()
    acct = f"C{rng.randrange(10**9)}"
    if r < 0.02:                                                    # drain: the classic PaySim fraud shape
        bal = round(rng.uniform(500_000, 2_000_000), 2)     # large drains are what the frozen model flags
        yield base(n, "drain", now, acct, type=rng.choice(["TRANSFER", "CASH_OUT"]), amount=bal,
                   oldbalanceOrg=bal, newbalanceOrig=0.0, nameDest=f"C{rng.randrange(10**9)}"), "1", "drain"
    elif r < 0.05:                                                  # malformed
        bad = rng.choice(["negative_amount", "missing_account", "bad_timestamp"])
        rec = base(n, "bad", now, acct)
        if bad == "negative_amount":
            rec["amount"] = -25.0
        elif bad == "missing_account":
            rec["nameOrig"] = None
        else:
            rec["event_time"] = "not-a-time"
        yield rec, "0", "malformed"
    elif r < 0.055:                                                 # velocity burst on one account
        for k in range(7):
            yield base(n * 10 + k, "burst", now + timedelta(milliseconds=50 * k), f"BURST{n}"), "0", "burst"
    else:
        yield base(n, "ok", now, acct, type=rng.choice(["PAYMENT", "CASH_IN"]),
                   amount=round(rng.uniform(5, 300), 2)), "0", "normal"


def dry_run(seconds: float, rate: float, seed: int) -> None:
    from processor import Processor
    from scorer import Scorer
    proc = Processor(Scorer(os.path.join(os.path.dirname(__file__), "..", "models", "v1")))
    rng, kinds, labels, n = random.Random(seed), Counter(), Counter(), 0
    now = datetime(2023, 1, 17, 16, 0, 0)
    batch = []
    for _ in range(int(seconds * rate)):
        n += 1
        now += timedelta(milliseconds=1000 / rate)
        for rec, label, kind in generate(rng, n, now):
            batch.append((rec, label, kind))
    outs = proc.handle_batch([b[0] for b in batch])
    for (_, label, kind), o in zip(batch, outs):
        kinds[(kind, o.kind)] += 1
    print("pipeline decision per kind of event:")
    for (kind, out), c in sorted(kinds.items()):
        print(f"  {kind:10s} -> {out:5s} {c}")


def live(a) -> None:
    global RUN_ID
    RUN_ID = f"{int(time.time())}"
    from confluent_kafka import Producer
    from serde import AvroCodec, SchemaRegistry
    codec = AvroCodec(SchemaRegistry(a.schema_registry)) if a.schema_registry else None
    p = Producer({"bootstrap.servers": a.bootstrap, "acks": "all", "enable.idempotence": True,
                  "partitioner": "murmur2_random", "linger.ms": 20, "compression.type": "lz4"})
    rng, n, sent, failed = random.Random(a.seed), 0, 0, []
    t0 = time.time()
    while time.time() - t0 < a.seconds:
        n += 1
        for rec, label, _ in generate(rng, n, datetime.now()):
            try:
                value = codec.encode(rec) if codec else json.dumps(rec).encode()
            except (ValueError, TypeError):                 # contract violation -> consumer DLQs it
                value = json.dumps(rec).encode()
            key = rec["nameOrig"].encode() if rec["nameOrig"] else None
            p.produce(a.topic, key=key, value=value, headers=[("label", label.encode())],
                      on_delivery=lambda e, _m: failed.append(e) if e else None)
            sent += 1
        p.poll(0)
        ahead = n / a.rate - (time.time() - t0)
        if ahead > 0:
            time.sleep(ahead)
    p.flush(30)
    print(f"sent {sent:,} events in {time.time() - t0:.0f}s, failed {len(failed)}")


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--bootstrap", default=BOOT)
    ap.add_argument("--topic", default="transactions")
    ap.add_argument("--schema-registry", default="http://localhost:8081", help="'' = send JSON")
    ap.add_argument("--seconds", type=float, default=60)
    ap.add_argument("--rate", type=float, default=100, help="ticks per second (bursts add a few events)")
    ap.add_argument("--seed", type=int, default=7)
    ap.add_argument("--dry-run", action="store_true")
    a = ap.parse_args()
    dry_run(a.seconds, a.rate, a.seed) if a.dry_run else live(a)
