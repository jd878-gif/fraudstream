"""Velocity parity: the streaming tracker must equal the definition the model was trained on."""
import random
from datetime import datetime, timedelta

from velocity import VelocityTracker

T0 = datetime(2026, 1, 1, 12, 0, 0)


def oracle(events):
    """Brute force straight from the definition. events = [(key, time)] in processing order."""
    out = []
    for i, (key, t) in enumerate(events):
        prior = [tt for kk, tt in events[:i] if kk == key]
        v5 = sum(1 for tt in prior if tt >= t - timedelta(minutes=5))
        v1h = sum(1 for tt in prior if tt >= t - timedelta(hours=1))
        out.append((v5, v1h))
    return out


def run(events):
    tracker = VelocityTracker()
    return [tracker.update(k, t) for k, t in events]


def test_first_event_is_zero_and_current_event_not_counted():
    assert run([("A", T0)]) == [(0, 0)]


def test_same_timestamp_events_count_each_other():
    assert run([("A", T0)] * 3) == [(0, 0), (1, 1), (2, 2)]


def test_five_minute_boundary_is_inclusive():
    assert run([("A", T0), ("A", T0 + timedelta(minutes=5))])[1] == (1, 1)
    assert run([("A", T0), ("A", T0 + timedelta(minutes=5, seconds=1))])[1] == (0, 1)


def test_one_hour_boundary_is_inclusive():
    assert run([("A", T0), ("A", T0 + timedelta(hours=1))])[1] == (0, 1)
    assert run([("A", T0), ("A", T0 + timedelta(hours=1, seconds=1))])[1] == (0, 0)


def test_keys_are_isolated():
    assert run([("A", T0), ("B", T0), ("A", T0), ("B", T0)]) == [(0, 0), (0, 0), (1, 1), (1, 1)]


def test_matches_oracle_on_random_in_order_streams():
    rng = random.Random(42)
    for _ in range(50):
        t = T0
        events = []
        for _ in range(200):
            t += timedelta(seconds=rng.choice([0, 0, 1, 30, 120, 299, 300, 301, 1800, 3599, 3600, 3601]))
            events.append((rng.choice("ABC"), t))
        assert run(events) == oracle(events)