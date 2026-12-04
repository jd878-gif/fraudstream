"""Streaming per-event scores must equal the training-path batch scores (golden file)."""
from pathlib import Path

import numpy as np
import pandas as pd
import pytest

from scorer import Scorer

ROOT = Path(__file__).resolve().parents[1]
MODEL_DIR = ROOT / "models" / "v1"
GOLDEN = ROOT / "tests" / "fixtures" / "golden_scores.csv"

pytestmark = pytest.mark.skipif(
    not (MODEL_DIR / "model.json").exists() or not GOLDEN.exists(),
    reason="frozen model or golden_scores.csv missing",
)


@pytest.fixture(scope="module")
def scorer():
    return Scorer(MODEL_DIR)


@pytest.fixture(scope="module")
def golden():
    return pd.read_csv(GOLDEN)


def _payload(row) -> dict:
    return {k: row[k] for k in ["type", "amount", "oldbalanceOrg", "newbalanceOrig", "oldbalanceDest",
                                "newbalanceDest", "geo_anomaly_flag", "new_device_flag", "merchant_risk_score"]}


def test_per_event_scores_match_golden(scorer, golden):
    got = np.array([
        scorer.score(_payload(r), r["transaction_velocity_5min"], r["transaction_velocity_1hour"],
                     int(r["step"]) % 24)
        for _, r in golden.iterrows()
    ])
    np.testing.assert_allclose(got, golden["expected_score"].to_numpy(), rtol=0, atol=1e-6)


def test_micro_batch_equals_per_event(scorer, golden):
    rows = [{**_payload(r), "velocity_5min": r["transaction_velocity_5min"],
             "velocity_1hour": r["transaction_velocity_1hour"], "hour_of_day": int(r["step"]) % 24}
            for _, r in golden.head(200).iterrows()]
    batch = scorer.score_many(rows)
    single = np.array([scorer.score_many([r])[0] for r in rows])
    np.testing.assert_allclose(batch, single, rtol=0, atol=1e-9)


def test_alert_decisions_match_golden(scorer, golden):
    alerts = [int(scorer.is_alert(s)) for s in golden["expected_score"]]
    assert alerts == golden["expected_alert"].tolist()


def test_missing_optional_fields_do_not_crash(scorer):
    s = scorer.score({"type": "PAYMENT", "amount": 10.0, "oldbalanceOrg": 100.0}, 0, 0, 3)
    assert 0.0 <= s <= 1.0