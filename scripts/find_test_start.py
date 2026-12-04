import sys
import pandas as pd

s = pd.read_csv(sys.argv[1], usecols=["step"])["step"]
t1, t2 = s.quantile([0.70, 0.85]).astype(int).tolist()
idx = int((s > t2).idxmax())
print(f"train ends at step <= {t1}, validation ends at step <= {t2}")
print(f"total rows {len(s):,}; first row with step > {t2}: {idx:,}")
print(f"rows from there on: {len(s) - idx:,}; share with step > {t2}: {(s.iloc[idx:] > t2).mean():.4f}")
print(f"file sorted by step: {s.is_monotonic_increasing}")