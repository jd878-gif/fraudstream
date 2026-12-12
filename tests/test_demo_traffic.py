"""The demo must keep producing what it promises, even if the model or rules change."""
import os
import random
import sys
from collections import Counter
from datetime import datetime, timedelta

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "scripts"))
import demo_traffic as demo  # noqa: E402
from processor import Processor  # noqa: E402
from scorer import Scorer  # noqa: E402


def test_demo_traffic_triggers_every_pipeline_outcome():
    proc = Processor(Scorer("models/v1"))
    rng, now, batch = random.Random(7), datetime(2023, 1, 17, 16), []
    for n in range(1, 4001):
        now += timedelta(milliseconds=5)
        batch.extend(demo.generate(rng, n, now))
    outs = proc.handle_batch([b[0] for b in batch])
    seen = Counter((b[2], o.kind) for b, o in zip(batch, outs))
    drains = seen[("drain", "alert")] + seen[("drain", "pass")]
    assert seen[("drain", "alert")] / drains > 0.9                   # model catches large drains
    assert seen[("burst", "alert")] > 0                              # velocity rule fires on bursts
    assert seen[("malformed", "dlq")] == sum(v for (k, _), v in seen.items() if k == "malformed")
    assert seen[("normal", "alert")] == 0                            # no false alarms on normal traffic
