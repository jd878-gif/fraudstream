"""
events.py
=========
Turns one row of the enhanced PaySim CSV into one Kafka message.

  key     = nameOrig (the account)  -> all events of an account go to ONE partition,
            in order. That ordering is what makes per-account velocity possible.
  value   = JSON with only what a payment system would know at decision time.
  headers = the ground-truth label, kept OUT of the value so the scoring path can
            never read it (only offline evaluation reads the header).

Dropped on purpose:
  transaction_velocity_*, customer_lifetime_*, days_since_last_transaction
      -> precomputed offline by the batch pipeline; the stream recomputes velocity itself.
  isFraud, chargeback_*, *_flag generator internals (late/out_of_order/duplicate)
      -> labels or simulator bookkeeping, never model inputs.
"""
from __future__ import annotations

import json
import math
from dataclasses import dataclass

VALUE_FIELDS = [
    "event_id", "event_time", "arrival_time", "step", "type", "amount",
    "nameOrig", "oldbalanceOrg", "newbalanceOrig",
    "nameDest", "oldbalanceDest", "newbalanceDest",
    "geo_anomaly_flag", "new_device_flag", "merchant_risk_score",
]


@dataclass
class Message:
    key: bytes | None
    value: bytes
    headers: list[tuple[str, bytes]]


def _jsonable(v):
    if v is None:
        return None
    if hasattr(v, "item"):               # numpy scalar -> python
        v = v.item()
    if isinstance(v, float) and math.isnan(v):
        return None
    return v


def to_message(record: dict) -> Message:
    value = {f: _jsonable(record.get(f)) for f in VALUE_FIELDS}
    key = _jsonable(record.get("nameOrig"))
    label = _jsonable(record.get("isFraud"))
    return Message(
        key=None if key is None else str(key).encode(),
        value=json.dumps(value, separators=(",", ":")).encode(),
        headers=[("label", str(int(label)).encode())] if label is not None else [],
    )