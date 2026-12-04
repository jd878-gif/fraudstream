"""
processor.py
============
Pure per-event logic (no Kafka): clean -> dedup -> velocity -> score -> rules.
Order matters: an event rejected by cleaning or dedup never touches the velocity
state, so bad/duplicate events cannot inflate anyone's velocity.
"""
from __future__ import annotations

from collections import Counter
from dataclasses import dataclass, field

from cleaning import SeenIds, clean_event, hour_of_day
from velocity import VelocityTracker


@dataclass
class Outcome:
    kind: str                      # "alert" | "pass" | "dlq"
    record: dict
    reasons: list[str] = field(default_factory=list)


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

    def handle(self, payload: dict) -> Outcome:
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
        score = float(self.scorer.score(p, float(v5), float(v1h), hour_of_day(res.event_time)))

        reasons: list[str] = []
        if self.scorer.is_alert(score):
            reasons.append("ml_score")
        if self.velocity_rule and v5 >= self.velocity_rule:
            reasons.append(f"velocity_5min>={self.velocity_rule}")

        record = {
            "event_id": event_id,
            "nameOrig": account,
            "event_time": res.event_time.isoformat(),
            "type": p.get("type"),
            "amount": p.get("amount"),
            "score": round(score, 6),
            "velocity_5min": v5,
            "velocity_1h": v1h,
            "reasons": reasons,
        }
        kind = "alert" if reasons else "pass"
        self.counts[kind] += 1
        return Outcome(kind, record, reasons)