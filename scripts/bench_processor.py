"""
bench_processor.py
Kafka-free benchmark: single-row vs batched scoring, plus a parity check that both
paths give identical kinds/reasons and the same scores.
"""
from __future__ import annotations

import argparse
import sys
import time
from pathlib import Path

import pandas as pd

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from events import VALUE_FIELDS          # noqa: E402
from processor import Processor          # noqa: E402
from scorer import Scorer                # noqa: E402


def single(scorer, rows):
    proc = Processor(scorer, velocity_rule=5)
    t = time.perf_counter()
    outs = [proc.handle(r) for r in rows]
    return time.perf_counter() - t, outs


def batched(scorer, rows, size):
    proc = Processor(scorer, velocity_rule=5)
    t = time.perf_counter()
    outs = []
    for i in range(0, len(rows), size):
        outs.extend(proc.handle_batch(rows[i:i + size]))
    return time.perf_counter() - t, outs


def compare(x, y):
    same, worst = True, 0.0
    for p, q in zip(x, y):
        if p.kind != q.kind or p.reasons != q.reasons:
            same = False
        if "score" in p.record and "score" in q.record:
            worst = max(worst, abs(p.record["score"] - q.record["score"]))
    return same, worst


def main(a) -> None:
    df = pd.read_csv(a.data, skiprows=lambda i: 0 < i <= a.skip, nrows=a.n)[VALUE_FIELDS]
    rows = df.astype(object).where(df.notna(), None).to_dict("records")
    n = len(rows)

    scorer = Scorer(a.model_dir)
    single(scorer, rows[:200])                    # warm-up
    batched(scorer, rows[:200], 200)

    ts, outs_s = single(scorer, rows)
    print(f"single       : {n / ts:>8,.0f} events/s  ({ts / n * 1e6:,.0f} us/event)")
    for size in (50, 200, 500):
        tb, outs_b = batched(scorer, rows, size)
        same, worst = compare(outs_s, outs_b)
        verdict = "PASS" if same and worst < 2e-6 else "FAIL"
        print(f"batch {size:>4}   : {n / tb:>8,.0f} events/s  ({tb / n * 1e6:,.0f} us/event)  "
              f"x{ts / tb:.1f} faster  parity {verdict} (max score diff {worst:.1e})")


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--data", required=True)
    ap.add_argument("--skip", type=int, default=5525591)
    ap.add_argument("--n", type=int, default=5000)
    ap.add_argument("--model-dir", default="models/v1")
    main(ap.parse_args())