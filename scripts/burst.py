"""
burst.py
Synthetic test for the velocity rule.
  BURST_i : 8 events, 30 s apart  -> events 6..8 have >= 5 prior events in 5 min
  SLOW_i  : 8 events, 10 min apart -> v5 stays 0 (negative control)
Usage:  python scripts/burst.py run     (produce)
        python scripts/burst.py check   (verify alerts)
Labels are "0": these events must never be counted as real fraud.

Restart drill: produce the events in two phases (--event-from 0 --event-to 4, then
--event-from 4 --event-to 8) with a consumer restart in between. Event times depend only
on the event index, so the two phases join up exactly like one uninterrupted run.
"""
from __future__ import annotations

import argparse
import json
from collections import Counter
from datetime import datetime, timedelta

from confluent_kafka import Producer

BOOT = "localhost:29092,localhost:39092,localhost:49092"
STEP = 400                                    # inside the test period
START = datetime(2023, 1, 1) + timedelta(hours=STEP)


def event(account: str, i: int, when: datetime) -> dict:
    return {
        "event_id": f"SYN-{account}-{i}",
        "event_time": when.isoformat(),
        "arrival_time": when.isoformat(),
        "step": STEP, "type": "PAYMENT", "amount": 50.0,
        "nameOrig": account,
        "oldbalanceOrg": 1000.0, "newbalanceOrig": 950.0,
        "nameDest": f"M{account}", "oldbalanceDest": 0.0, "newbalanceDest": 0.0,
        "geo_anomaly_flag": 0, "new_device_flag": 0, "merchant_risk_score": 0.1,
    }


def run(a) -> None:
    end = a.events if a.event_to is None else a.event_to
    evs = []
    for k in range(a.accounts):
        for i in range(a.event_from, end):
            evs.append(event(f"BURST_{k}", i, START + timedelta(seconds=30 * i + k)))
            evs.append(event(f"SLOW_{k}", i, START + timedelta(seconds=600 * i + k)))
    evs.sort(key=lambda e: e["event_time"])

    failed = []
    p = Producer({"bootstrap.servers": a.bootstrap, "acks": "all",
                  "enable.idempotence": True, "partitioner": "murmur2_random"})
    for e in evs:
        p.produce(a.topic, key=e["nameOrig"].encode(), value=json.dumps(e).encode(),
                  headers=[("label", "0")],
                  on_delivery=lambda err, _m: failed.append(err) if err else None)
        p.poll(0)
    p.flush()
    print(f"sent {len(evs)} events (event index {a.event_from}..{end - 1}), failed {len(failed)}")
    if failed:
        raise SystemExit(1)


def check(a) -> None:
    from eval_alerts import read_all
    vel, tot = Counter(), Counter()
    for val, _ in read_all(a.bootstrap, a.alerts_topic):
        r = json.loads(val)
        kind = r["nameOrig"].split("_")[0]
        tot[kind] += 1
        if any(x.startswith("velocity") for x in r["reasons"]):
            vel[kind] += 1
    expected = a.accounts * max(a.events - a.rule, 0)
    print(f"alerts by account group: {dict(tot)}")
    print(f"velocity alerts: BURST {vel['BURST']} (expected {expected}), SLOW {vel['SLOW']} (expected 0)")
    print("PASS" if vel["BURST"] == expected and vel["SLOW"] == 0 else "FAIL")


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("mode", choices=["run", "check"])
    ap.add_argument("--bootstrap", default=BOOT)
    ap.add_argument("--topic", default="transactions-burst")
    ap.add_argument("--alerts-topic", default="fraud-alerts-burst")
    ap.add_argument("--accounts", type=int, default=20)
    ap.add_argument("--events", type=int, default=8)
    ap.add_argument("--rule", type=int, default=5)
    ap.add_argument("--event-from", type=int, default=0,
                    help="first event index to produce (restart drill phase split)")
    ap.add_argument("--event-to", type=int, default=None,
                    help="one past the last event index to produce (default: --events)")
    a = ap.parse_args()
    run(a) if a.mode == "run" else check(a)