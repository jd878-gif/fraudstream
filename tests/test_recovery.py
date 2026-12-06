from collections import Counter
from datetime import datetime, timedelta

from confluent_kafka import TopicPartition

from cleaning import SeenIds
from recovery import warm_start
from velocity import VelocityTracker

T0 = datetime(2026, 1, 1, 12, 0, 0)


class StubProc:
    """Same prepare() contract as Processor: dedup first, then velocity."""

    def __init__(self):
        self.seen = SeenIds()
        self.tracker = VelocityTracker()
        self.counts = Counter()

    def prepare(self, payload):
        if not self.seen.first_time(payload["event_id"]):
            self.counts["dlq:duplicate_event_id"] += 1
            return None
        v5, v1h = self.tracker.update(payload["acct"], payload["t"])
        self.counts["pass"] += 1
        return v5, v1h


class Msg:
    def __init__(self, p, off, payload):
        self._p, self._off = p, off
        import json
        self._v = json.dumps({**payload, "t": None}).encode()
        self.payload = payload

    def error(self):
        return None

    def partition(self):
        return self._p

    def offset(self):
        return self._off

    def value(self):
        return self._v


class FakeReplayConsumer:
    """Serves messages per partition in offset order, even beyond the requested end
    (the real consumer would too), so the end-offset guard is exercised."""

    def __init__(self, logs):
        self.logs = logs                 # partition -> list[Msg]
        self.pos, self.paused = {}, set()

    def get_watermark_offsets(self, tp, timeout=10):
        return 0, len(self.logs[tp.partition])

    def assign(self, tps):
        self.pos = {tp.partition: tp.offset for tp in tps}

    def pause(self, tps):
        self.paused |= {tp.partition for tp in tps}

    def consume(self, num_messages, timeout):
        out = []
        for p, off in list(self.pos.items()):
            if p in self.paused:
                continue
            chunk = self.logs[p][off:off + num_messages]
            self.pos[p] = off + len(chunk)
            out += chunk
        return out

    def close(self):
        pass


def _fake_log(n):
    """One account, one event every 30 s; payload carries real datetimes."""
    return [Msg(0, i, {"event_id": f"e{i}", "acct": "C1", "t": T0 + timedelta(seconds=30 * i)})
            for i in range(n)]


def _patch_payloads(proc_cls, log):
    """json cannot carry datetimes: make prepare() read them from the Msg objects."""
    by_id = {m.payload["event_id"]: m.payload for m in log}

    class P(proc_cls):
        def prepare(self, payload):
            return super().prepare(by_id[payload["event_id"]])
    return P()


def test_warm_start_rebuilds_only_processed_window_and_keeps_counts():
    log = _fake_log(10)
    proc = _patch_payloads(StubProc, log)
    proc.counts["pass"] = 7                              # live counters must survive
    committed = [TopicPartition("t", 0, 6)]              # offsets 0..5 are processed

    stats = warm_start("t", committed, proc, per_partition=4,
                       consumer=FakeReplayConsumer({0: log}))

    assert stats["replayed"] == 4                        # offsets 2..5 only
    assert proc.counts == Counter({"pass": 7})           # replay did not pollute
    # next live event (offset 6) sees 4 prior events inside 5 min, like an unbroken run
    v5, v1h = proc.tracker.update("C1", T0 + timedelta(seconds=30 * 6))
    assert (v5, v1h) == (4, 4)
    # event 5 was replayed, so a re-delivered copy of it is recognised as a duplicate
    assert proc.seen.first_time("e5") is False
    # event 6 was NOT replayed: it is still new
    assert proc.seen.first_time("e6") is True


def test_nothing_committed_means_nothing_to_replay():
    log = _fake_log(5)
    proc = _patch_payloads(StubProc, log)
    stats = warm_start("t", [TopicPartition("t", 0, -1001)], proc, 100,
                       consumer=FakeReplayConsumer({0: log}))
    assert stats["replayed"] == 0 and stats["partitions"] == 0
