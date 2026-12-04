"""
velocity.py
===========
Per-key trailing event counts for the streaming path.

Semantics are copied exactly from FraudSentinel's
enhancement_pipeline._compute_velocity (the definition the model was trained on):

  * velocity_5min  = number of PRIOR events of the same key with t >= event_time - 5 min
  * velocity_1hour = number of PRIOR events of the same key with t >= event_time - 1 hour
  * the current event is NOT counted; it is appended after counting
  * a prior event with the same timestamp DOES count (>=)

Assumption: events of one key arrive in non-decreasing event_time order
(true per partition if the topic is keyed by account). Late / out-of-order
events are handled in Stage 3 with watermarks, not here.
"""
from __future__ import annotations

from collections import defaultdict, deque
from datetime import datetime, timedelta

FIVE_MIN = timedelta(minutes=5)
ONE_HOUR = timedelta(hours=1)


class VelocityTracker:
    def __init__(self) -> None:
        self._recent: dict[str, deque[datetime]] = defaultdict(deque)

    def update(self, key: str, event_time: datetime) -> tuple[int, int]:
        """Return (velocity_5min, velocity_1hour) for this event, then record it."""
        recent = self._recent[key]
        cutoff_1h = event_time - ONE_HOUR
        cutoff_5m = event_time - FIVE_MIN
        while recent and recent[0] < cutoff_1h:
            recent.popleft()
        v1h = len(recent)
        v5 = sum(1 for t in recent if t >= cutoff_5m)
        recent.append(event_time)
        return v5, v1h