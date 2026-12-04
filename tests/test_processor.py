from processor import Processor


class FakeScorer:
    def __init__(self, score=0.0, threshold=0.5):
        self._score, self._thr, self.calls = score, threshold, []

    def score(self, payload, velocity_5min, velocity_1hour, hour_of_day):
        self.calls.append((velocity_5min, velocity_1hour, hour_of_day))
        return self._score
    def score_many(self, rows):
        for r in rows:
            self.calls.append((r["velocity_5min"], r["velocity_1hour"], r["hour_of_day"]))
        return [self._score] * len(rows)

    def is_alert(self, s):
        return s >= self._thr


def ev(event_id, minute, account="C1", amount=100.0, event_time=None):
    return {
        "event_id": event_id,
        "event_time": event_time or f"2024-01-01T10:{minute:02d}:00",
        "step": 1, "type": "TRANSFER", "amount": amount, "nameOrig": account,
    }


def test_clean_low_score_passes():
    p = Processor(FakeScorer(0.1), velocity_rule=0)
    out = p.handle(ev("a", 0))
    assert out.kind == "pass" and out.reasons == []


def test_ml_alert():
    p = Processor(FakeScorer(0.9), velocity_rule=0)
    out = p.handle(ev("a", 0))
    assert out.kind == "alert" and out.reasons == ["ml_score"]


def test_velocity_rule_fires_on_prior_events():
    p = Processor(FakeScorer(0.0), velocity_rule=2)
    kinds = [p.handle(ev(i, m)).kind for m, i in enumerate("abc")]
    assert kinds == ["pass", "pass", "alert"]      # 3rd event has 2 prior events


def test_both_reasons():
    p = Processor(FakeScorer(0.9), velocity_rule=1)
    p.handle(ev("a", 0))
    out = p.handle(ev("b", 1))
    assert out.reasons == ["ml_score", "velocity_5min>=1"]


def test_hour_passed_to_scorer():
    s = FakeScorer()
    Processor(s).handle(ev("a", 0))
    assert s.calls[0][2] == 10


def test_duplicate_goes_to_dlq_and_does_not_inflate_velocity():
    s = FakeScorer()
    p = Processor(s, velocity_rule=0)
    p.handle(ev("a", 0))
    dup = p.handle(ev("a", 0))
    p.handle(ev("b", 1))
    assert dup.kind == "dlq" and dup.reasons == ["duplicate_event_id"]
    assert s.calls[1][0] == 1                       # velocity 1, not 2


def test_invalid_event_to_dlq_without_touching_velocity():
    s = FakeScorer()
    p = Processor(s, velocity_rule=0)
    bad = p.handle(ev("a", 0, amount=-5))
    p.handle(ev("b", 1))
    assert bad.kind == "dlq" and bad.reasons == ["negative_amount"]
    assert s.calls[0][0] == 0


def test_bad_timestamp_to_dlq():
    out = Processor(FakeScorer()).handle(ev("a", 0, event_time="garbage"))
    assert out.kind == "dlq" and out.reasons == ["bad_timestamp"]


def test_missing_account_to_dlq():
    e = ev("a", 0)
    e["nameOrig"] = None
    out = Processor(FakeScorer()).handle(e)
    assert out.kind == "dlq" and out.reasons == ["missing_account"]

def test_batch_matches_single():
    evs = [ev(str(i), i, account=f"C{i % 2}") for i in range(8)] + [ev("0", 0)]
    p1 = Processor(FakeScorer(0.0), velocity_rule=2)
    one = [p1.handle(e) for e in evs]
    many = Processor(FakeScorer(0.0), velocity_rule=2).handle_batch(evs)
    assert [(o.kind, o.reasons) for o in one] == [(o.kind, o.reasons) for o in many]