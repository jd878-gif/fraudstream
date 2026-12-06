# FraudStream: real-time fraud detection on Apache Kafka

A streaming extension of [FraudSentinel](https://github.com/jd878-gif/fraud-sentinel). PaySim transactions are replayed into a 3-broker Kafka (KRaft) cluster, validated, scored by a frozen XGBoost model plus a velocity rule layer, and alerts are written back to Kafka. Everything runs locally (Docker Compose, no cloud cost).

This repo is built around **measured claims**: each number below comes from a script in `scripts/` or a test in `tests/`. Limitations are listed explicitly at the end.

## Architecture

```mermaid
flowchart LR
  P["producer.py<br/>PaySim replay<br/>key = nameOrig"] --> T[("transactions<br/>6 partitions, RF 3")]
  T --> C["consumer.py<br/>clean, dedup, velocity,<br/>batch score, rules"]
  C --> A[("fraud-alerts")]
  C --> D[("transactions.dlq")]
  A --> E["eval_alerts.py<br/>reads label header"]
```

- **Cluster:** 3 combined broker+controller nodes (Kafka 4.x KRaft), replication factor 3, `min.insync.replicas=2`, auto topic creation off.
- **Producer:** idempotent, `acks=all`, `murmur2_random` partitioner, lz4. Key = `nameOrig` (per-account ordering). The ground-truth label `isFraud` is never in the message value; it travels as a `label` header that only the evaluation script reads.
- **Consumer:** clean (reason codes, bad events to `transactions.dlq`) -> `event_id` dedup -> per-account velocity (5 min, 1 h) -> **batched** XGBoost scoring -> rule layer. Offsets are committed only after every output message is acknowledged (at-least-once).
- **Hybrid decision:** the frozen model does not use velocity features (they carry no gain in `model_metadata.json`), so velocity is used in a rule layer: an event alerts if the ML score crosses the threshold **or** it has at least N prior events in 5 minutes. Every alert carries `reasons`.

## Results

| Check | Result |
| --- | --- |
| Single broker killed during a 60,000-message produce | 0 lost, 0 duplicated |
| Two of three brokers killed (min ISR 2 not met) | Writes stalled, then all 60,000 delivered after recovery, 0 failed, 0 duplicated |
| Held-out replay: 200,000 events, 201 fraud (first 200k rows after the validation/test boundary, step > 378) | precision 0.931, recall 0.811 |
| Offline test split (same model, same threshold) | precision 0.980, recall 0.755 |
| False-positive rate, streaming vs offline | 6.0e-5 vs 6.6e-5 |
| Dead-letter queue on the 200k replay | 641 events (0.32%), 0 of them fraud |
| Velocity rule on synthetic bursts | 60 of 60 expected alerts, 0 alerts on the slow control accounts |
| Scoring throughput, single-row vs batched (processor only) | 430 vs 29,000 events/s (67x), max score difference 0.0 |
| End-to-end through Kafka (laptop, 3 Docker brokers) | ~4,700 msg/s |

The precision gap between streaming and offline is a base-rate effect (0.101% fraud in this slice vs 0.436% in the full test split): the false-positive rate and recall match, which is what the parity checks are meant to show. With 201 fraud cases the recall interval is wide (about 0.76 to 0.87).

## Findings worth knowing

- The deployed model ignores `velocity_*`, `geo_anomaly_flag` and `new_device_flag`; most of its PR-AUC (0.981) comes from PaySim's simulator pattern (balance features). Dropping balance features collapses it (see FraudSentinel README).
- PaySim accounts almost never repeat (49,427 distinct `nameOrig` in 50,000 events), so a per-account velocity rule can only be validated on synthetic bursts, not on real traffic.
- FraudSentinel's injected duplicates receive a **new** `event_id`, so `event_id` dedup does not catch them. A true replay of the same `event_id` is caught (8,966 of 8,966 in a test).
- Row-by-row XGBoost scoring spent 97% of consumer time in `scorer.score` (2.2 ms per event, mostly per-call overhead). Batching removed it without changing a single score.

## Training/serving parity

`tests/` guard that serving matches training: velocity window definition (prior events only, `t >= event_time - window`), golden-file score parity against the training-time scorer (tolerance 1e-6), cleaning rules, and batch-vs-single equivalence. Run `pytest -q` (39 tests).

## Run it

Prerequisites: Docker Desktop, Python 3.12, the enhanced PaySim CSV produced by FraudSentinel (not included here).

```powershell
py -3.12 -m venv .venv
.\.venv\Scripts\Activate.ps1
pip install -r requirements.txt
pytest -q

docker compose up -d

# topics (auto-create is off)
docker exec kafka-1 /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka-1:19092 --create --topic transactions --partitions 6 --replication-factor 3
docker exec kafka-1 /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka-1:19092 --create --topic fraud-alerts --partitions 6 --replication-factor 3
docker exec kafka-1 /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka-1:19092 --create --topic transactions.dlq --partitions 3 --replication-factor 3

# replay and score
python src\producer.py --data <enhanced_final.csv> --topic transactions --rate 5000 --limit 200000
python src\consumer.py --exit-after-idle 20

# evaluate with the label header
python scripts\eval_alerts.py
```

Other scripts: `scripts/burst.py` (synthetic velocity test), `scripts/bench_processor.py` (Kafka-free throughput and parity benchmark), `scripts/find_test_start.py` (locate the test split in the CSV), `scripts/make_golden.py` (regenerate the golden score file).

## Known limitations

- Velocity state is in memory: it resets when the consumer restarts.
- Per-key event-time order is assumed; the 2% injected out-of-order events are not yet evaluated.
- Delivery is at-least-once with idempotent producers; Kafka transactions (exactly-once) are not used.
- Everything ran on one laptop; throughput numbers are not cluster benchmarks.
- The velocity-rule threshold (5 events in 5 minutes) is a placeholder, not calibrated on real data.
- End-to-end latency percentiles with a live producer are not measured yet.

## Roadmap

State recovery on restart, consumer-group rebalance and kill drills, event-time handling with out-of-order data, live latency baseline, Avro + Schema Registry, alert sinks, monitoring.
