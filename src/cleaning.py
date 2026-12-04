"""
cleaning.py
===========
Per-event validation for the streaming path. Mirrors FraudSentinel's
train_model.load_and_clean so the stream accepts/rejects the same rows training did,
with two deliberate differences (documented, both tested):

  * No label rule: training drops rows with a null isFraud; at scoring time the label
    does not exist, so it is not required.
  * Streaming-only rule: event_time must parse. Training never reads event_time (it
    uses `step`), but the stream builds velocity windows from event_time, so a
    corrupted timestamp must go to the dead-letter topic.

Training rules kept:
  * step, type, amount must be present
  * amount must be numeric and >= 0
  * merchant_risk_score outside [0, 1] (e.g. injected 99.9) is not dropped: it is blanked
  * duplicate event_id -> dropped (SeenIds)

Known gap (a real finding): FraudSentinel's injected duplicates get a NEW event_id,
so event_id dedup, in training and here, does not catch them.
"""
from __future__ import annotations

import math
from collections import OrderedDict
from dataclasses import dataclass
from datetime import datetime


@dataclass
class CleanResult:
    ok: bool
    payload: dict | None = None
    event_time: datetime | None = None
    reason: str | None = None          # DLQ reason code when ok is False


def _num(value):
    if value is None or value == "":
        return None
    try:
        out = float(value)
    except (TypeError, ValueError):
        return None
    return None if math.isnan(out) else out


def clean_event(payload: dict) -> CleanResult:
    step, amount, tx_type = _num(payload.get("step")), _num(payload.get("amount")), payload.get("type")
    if step is None or amount is None or tx_type is None or tx_type == "" or tx_type != tx_type:   # != : NaN
        return CleanResult(False, reason="missing_required")
    if amount < 0:
        return CleanResult(False, reason="negative_amount")
    try:
        event_time = datetime.fromisoformat(str(payload.get("event_time")))
    except ValueError:
        return CleanResult(False, reason="bad_timestamp")

    out = dict(payload)
    out["step"] = int(step)
    out["amount"] = amount
    mrs = _num(payload.get("merchant_risk_score"))
    out["merchant_risk_score"] = mrs if mrs is not None and 0.0 <= mrs <= 1.0 else None
    return CleanResult(True, payload=out, event_time=event_time)


def hour_of_day(event_time: datetime) -> int:
    """PaySim: 1 step = 1 hour from a midnight epoch, so this equals step % 24."""
    return event_time.hour


class SeenIds:
    """Bounded event_id memory. first_time() is False for a repeat."""

    def __init__(self, capacity: int = 1_000_000) -> None:
        self._ids: OrderedDict[str, None] = OrderedDict()
        self._cap = capacity

    def first_time(self, event_id: str) -> bool:
        if event_id in self._ids:
            self._ids.move_to_end(event_id)
            return False
        self._ids[event_id] = None
        if len(self._ids) > self._cap:
            self._ids.popitem(last=False)
        return True