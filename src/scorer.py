"""
scorer.py
=========
Per-event fraud scoring for the streaming path, using the frozen FraudSentinel model.

Loads models/v1/model.json + model_metadata.json and scores one event (or a
micro-batch) through fraud_features.build_feature_vector, the same feature code the
model was trained with. tests/test_scorer_parity.py proves the scores equal the
batch training-path scores.
"""
from __future__ import annotations

import json
from pathlib import Path

import numpy as np
import xgboost as xgb

from fraud_features import build_feature_vector


class Scorer:
    def __init__(self, model_dir: str | Path) -> None:
        d = Path(model_dir)
        meta = json.loads((d / "model_metadata.json").read_text())
        self.columns: list[str] = meta["feature_columns"]
        self.threshold: float = float(meta["threshold"])
        self.best_iteration: int = int(meta["best_iteration"])
        self.booster = xgb.Booster()
        self.booster.load_model(str(d / "model.json"))

    def score_many(self, rows: list[dict]) -> np.ndarray:
        """rows: dicts with the raw payload fields plus
        velocity_5min, velocity_1hour, hour_of_day (computed by the stream, not read from the payload)."""
        X = np.array(
            [build_feature_vector(r, r.get("velocity_5min", 0), r.get("velocity_1hour", 0),
                                  int(r["hour_of_day"]), self.columns) for r in rows],
            dtype=np.float64,
        )
        dm = xgb.DMatrix(X, feature_names=self.columns)
        return self.booster.predict(dm, iteration_range=(0, self.best_iteration + 1))

    def score(self, payload: dict, velocity_5min: float, velocity_1hour: float, hour_of_day: int) -> float:
        row = {**payload, "velocity_5min": velocity_5min,
               "velocity_1hour": velocity_1hour, "hour_of_day": hour_of_day}
        return float(self.score_many([row])[0])

    def is_alert(self, score: float) -> bool:
        return score >= self.threshold      # same rule as train_model.evaluate