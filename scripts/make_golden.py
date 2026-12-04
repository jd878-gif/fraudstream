"""
make_golden.py  -- run ONCE inside the FraudSentinel repo (its venv), not in fraudstream.

Writes tests/fixtures/golden_scores.csv: a sample of real test-split rows together with the
scores the TRAINING path (batch feature frame -> booster) gives them. FraudStream's
per-event scorer must reproduce these numbers.
"""
import argparse
import json
import sys
from pathlib import Path

import numpy as np
import pandas as pd
import xgboost as xgb

sys.path.insert(0, ".")                      # FraudSentinel repo root
from fraud_features import build_feature_frame
from train_model import load_and_clean, time_split

RAW = ["step", "type", "amount", "oldbalanceOrg", "newbalanceOrig", "oldbalanceDest", "newbalanceDest",
       "geo_anomaly_flag", "new_device_flag", "merchant_risk_score",
       "transaction_velocity_5min", "transaction_velocity_1hour", "isFraud"]


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--data", required=True)
    ap.add_argument("--model-dir", required=True)
    ap.add_argument("--out", required=True)
    ap.add_argument("--n-random", type=int, default=1500)
    ap.add_argument("--n-fraud", type=int, default=500)
    ap.add_argument("--n-null", type=int, default=100)
    a = ap.parse_args()

    meta = json.loads((Path(a.model_dir) / "model_metadata.json").read_text())
    cols = meta["feature_columns"]
    booster = xgb.Booster()
    booster.load_model(str(Path(a.model_dir) / "model.json"))

    _, _, test = time_split(load_and_clean(a.data))
    parts = [test.sample(min(a.n_random, len(test)), random_state=0)]
    fr = test[test["isFraud"] == 1]
    parts.append(fr.sample(min(a.n_fraud, len(fr)), random_state=1))
    nl = test[pd.to_numeric(test["merchant_risk_score"], errors="coerce").isna()]
    parts.append(nl.sample(min(a.n_null, len(nl)), random_state=2))
    sample = pd.concat(parts).drop_duplicates(subset="event_id")[RAW].reset_index(drop=True)

    X = build_feature_frame(sample)[cols].to_numpy()
    dm = xgb.DMatrix(X, feature_names=cols)
    sample["expected_score"] = booster.predict(dm, iteration_range=(0, int(meta["best_iteration"]) + 1))
    sample["expected_alert"] = (sample["expected_score"] >= float(meta["threshold"])).astype(int)
    Path(a.out).parent.mkdir(parents=True, exist_ok=True)
    sample.to_csv(a.out, index=False)
    print(f"wrote {a.out}: {len(sample)} rows, {int(sample['expected_alert'].sum())} alerts, "
          f"{int(sample['isFraud'].sum())} fraud")


if __name__ == "__main__":
    main()