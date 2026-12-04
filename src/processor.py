"""
processor.py
============
Per-event logic split in two phases so scoring can be batched:
  prepare():  clean -> dedup -> velocity   (sequential, order-sensitive state)
  finalize(): rules on the score
handle() = prepare + single score + finalize.  handle_batch() = prepare each,
ONE score_many() call, finalize each. Both give identical results.
"""
from __future__ import annotations

from collections import Counter
from dataclasses import dataclass, field
from datetime import datetime

from cleaning import SeenIds, clean_event, hour_of_day
from velocity import VelocityTracker


@dataclass
class Outcome:
    kind: str                      # "alert" | "pass" | "dlq"
    record: dict
    reasons: list[str] = field(default_factory=list)


@dataclass
class Pending:
    payload: dict
    event_id: object
    account: str
    event_time: datetime
    v5: int
    v1h: int
    hour: int


class Processor:
    def __init__(self, scorer, velocity_rule: int = 5, seen=None, tracker=None):
        self.scorer = scorer
        self.velocity_rule = velocity_rule      # 0 / None disables the rule
        self.seen = SeenIds() if seen is None else seen
        self.tracker = VelocityTracker() if tracker is None else tracker
        self.counts: Counter = Counter()

    def _dlq(self, reason: str, original) -> Outcome:
        self.counts["dlq"] += 1
        self.counts[f"dlq:{reason}"] += 1
        return Outcome("dlq", {"reason": reason, "original": original}, [reason])

    def prepare(self, payload: dict):
        res = clean_event(payload)
        if not res.ok:
            return self._dlq(res.reason, payload)
        p = res.payload
        account = p.get("nameOrig")
        if not account:
            return self._dlq("missing_account", payload)
        event_id = p.get("event_id")
        if event_id is not None and not self.seen.first_time(str(event_id)):
            return self._dlq("duplicate_event_id", payload)
        v5, v1h = self.tracker.update(str(account), res.event_time)
        return Pending(p, event_id, str(account), res.event_time, v5, v1h,
                       hour_of_day(res.event_time))

    def finalize(self, x: Pending, score) -> Outcome:
        score = float(score)
        reasons: list[str] = []
        if self.scorer.is_alert(score):
            reasons.append("ml_score")
        if self.velocity_rule and x.v5 >= self.velocity_rule:
            reasons.append(f"velocity_5min>={self.velocity_rule}")
        record = {
            "event_id": x.event_id,
            "nameOrig": x.account,
            "event_time": x.event_time.isoformat(),
            "type": x.payload.get("type"),
            "amount": x.payload.get("amount"),
            "score": round(score, 6),
            "velocity_5min": x.v5,
            "velocity_1h": x.v1h,
            "reasons": reasons,
        }
        kind = "alert" if reasons else "pass"
        self.counts[kind] += 1
        return Outcome(kind, record, reasons)

    @staticmethod
    def scoring_row(x: Pending) -> dict:
        # THE one adapter to Scorer.score_many's row format (assumed names below).
        return {**x.payload, "velocity_5min": float(x.v5),
                "velocity_1hour": float(x.v1h), "hour_of_day": x.hour}

    def handle(self, payload: dict) -> Outcome:
        x = self.prepare(payload)
        if isinstance(x, Outcome):
            return x
        score = self.scorer.score(x.payload, float(x.v5), float(x.v1h), x.hour)
        return self.finalize(x, score)

    def handle_batch(self, payloads: list[dict]) -> list[Outcome]:
        slots = [self.prepare(p) for p in payloads]
        todo = [i for i, s in enumerate(slots) if isinstance(s, Pending)]
        if todo:
            scores = self.scorer.score_many([self.scoring_row(slots[i]) for i in todo])
            for i, sc in zip(todo, scores):
                slots[i] = self.finalize(slots[i], sc)
        return slots