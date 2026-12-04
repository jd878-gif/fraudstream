"""Streaming validation must accept/reject like the training cleaner (see cleaning.py header)."""
from datetime import datetime

import numpy as np
import pandas as pd

from cleaning import SeenIds, clean_event, hour_of_day

OK = {"event_id": "E1", "step": 5, "type": "PAYMENT", "amount": 10.0,
      "event_time": "2023-01-01T05:00:00", "merchant_risk_score": 0.4}


def oracle_keep(df: pd.DataFrame) -> pd.Series:
    """train_model.load_and_clean minus the label rule (no isFraud at scoring time)."""
    keep = df[["step", "type", "amount"]].notna().all(axis=1)
    keep &= pd.to_numeric(df["amount"], errors="coerce").ge(0)
    return keep


def test_valid_event_passes_and_is_normalised():
    r = clean_event(OK)
    assert r.ok and r.payload["step"] == 5 and r.event_time == datetime(2023, 1, 1, 5)


def test_rejections_carry_reason_codes():
    assert clean_event({**OK, "amount": -5}).reason == "negative_amount"
    assert clean_event({**OK, "amount": None}).reason == "missing_required"
    assert clean_event({**OK, "type": ""}).reason == "missing_required"
    assert clean_event({**OK, "step": float("nan")}).reason == "missing_required"
    assert clean_event({**OK, "event_time": "CORRUPTED_TIMESTAMP_9999-99-99"}).reason == "bad_timestamp"


def test_out_of_range_risk_score_is_blanked_not_dropped():
    for bad in (99.9, -0.1, "x", None, float("nan")):
        r = clean_event({**OK, "merchant_risk_score": bad})
        assert r.ok and r.payload["merchant_risk_score"] is None
    assert clean_event({**OK, "merchant_risk_score": 1.0}).payload["merchant_risk_score"] == 1.0


def test_zero_amount_is_kept():
    assert clean_event({**OK, "amount": 0.0}).ok


def test_matches_training_cleaner_on_random_messy_rows():
    rng = np.random.default_rng(7)
    n = 3000
    df = pd.DataFrame({
        "step": rng.integers(1, 744, n).astype(float),
        "type": rng.choice(["PAYMENT", "TRANSFER", None], n, p=[0.45, 0.45, 0.10]),
        "amount": rng.normal(100, 200, n),
        "event_time": "2023-01-01T05:00:00",
    })
    df.loc[rng.random(n) < 0.05, "amount"] = np.nan
    df.loc[rng.random(n) < 0.05, "step"] = np.nan
    expected = oracle_keep(df)
    got = pd.Series([clean_event(r).ok for r in df.to_dict("records")])
    assert (got.to_numpy() == expected.to_numpy()).all()


def test_hour_of_day_equals_step_mod_24_for_paysim_timestamps():
    for step in (1, 2, 23, 24, 25, 743):
        et = datetime.fromisoformat("2023-01-01T00:00:00") + pd.Timedelta(hours=step)
        assert hour_of_day(et) == step % 24


def test_seen_ids_dedup_and_bound():
    s = SeenIds(capacity=2)
    assert s.first_time("a") and not s.first_time("a")
    assert s.first_time("b") and s.first_time("c")      # "a" evicted (oldest)
    assert s.first_time("a")