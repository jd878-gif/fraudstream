# FraudStream: real-time fraud detection on Apache Kafka

**In short:** a payment stream is scored in real time (median decision about 74 ms on a laptop), suspicious transactions become alerts in Kafka and Postgres, bad data goes to a dead-letter queue, and the system survives broker and consumer crashes without losing events or per-account state. Avro + Schema Registry define the data contract; Prometheus + Grafana show lag, alert rate, DLQ rate and latency.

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
  A --> S["sink_postgres.py<br/>idempotent upsert"] --> PG[("Postgres<br/>fraud_alerts, dead_letters")]
  D --> S
  SR["Schema Registry<br/>Avro contract"] -.-> P
  SR -.-> C
  C -. "/metrics" .-> PR["Prometheus"] --> G["Grafana dashboard"]
  T -. "on (re)assignment:<br/>replay processed events" .-> R["recovery.py<br/>rebuild velocity + dedup state"]
  R -.-> C
```

- **Cluster:** 3 combined broker+controller nodes (Kafka 4.x KRaft), replication factor 3, `min.insync.replicas=2`, auto topic creation off.
- **Producer:** idempotent, `acks=all`, `murmur2_random` partitioner, lz4. Key = `nameOrig` (per-account ordering). The ground-truth label `isFraud` is never in the message value; it travels as a `label` header that only the evaluation script reads.
- **Consumer:** clean (reason codes, bad events to `transactions.dlq`) -> `event_id` dedup -> per-account velocity (5 min, 1 h) -> **batched** XGBoost scoring -> rule layer. Offsets are committed only after every output message is acknowledged (at-least-once).
- **State recovery:** velocity windows and seen event ids live in memory. When partitions are assigned (restart or rebalance), the consumer replays the last N already-processed events per partition through the same cleaning/dedup/velocity path (no scoring, no outputs, its own throw-away consumer) so the state matches an uninterrupted run.
- **Data contract (Avro + Schema Registry):** `schemas/transaction.avsc`, registered under `transactions-value` with BACKWARD compatibility. Wire format is the Confluent one (magic byte + schema id + Avro). The consumer accepts Avro **and** JSON in the same topic (the first byte tells them apart), so old JSON data and the earlier drills keep working. A registry outage stops the consumer without committing; it never pushes good events to the DLQ. Rows that break the contract are sent as JSON and dead-lettered by the consumer. The fraud label is not in the schema.
- **Alert sink:** `sink_postgres.py` reads `fraud-alerts` and `transactions.dlq` into Postgres with `INSERT ... ON CONFLICT DO NOTHING` (key = `event_id`, else topic/partition/offset), and commits the Kafka offset only after the database commit. A replayed batch therefore cannot create a second alert row, which is how the at-least-once duplicates stop at the sink.
- **Monitoring:** the consumer exposes Prometheus metrics (`--metrics-port 8000`): events, alerts by reason, DLQ by reason, decision-latency histogram, per-stage batch time, consumer lag per partition. Grafana loads the dashboard from `monitoring/grafana/dashboards/fraudstream.json`.
- **Hybrid decision:** the frozen model does not use velocity features (they carry no gain in `model_metadata.json`), so velocity is used in a rule layer: an event alerts if the ML score crosses the threshold **or** it has at least N prior events in 5 minutes. Every alert carries `reasons`.

## Results

| Check | Result |
| --- | --- |
| Single broker killed during a 60,000-message produce | 0 lost, 0 duplicated |
| Two of three brokers killed (min ISR 2 not met) | Writes stalled, then all 60,000 delivered after recovery, 0 failed, 0 duplicated |
| Consumer hard-killed mid-run (2 consumers, 1 group, 50,000 events) | Lag 0; DLQ 168 and alerts 10, same totals as an uninterrupted control run; the survivor resumed exactly at the dead consumer's committed offsets |
| Restart without state recovery (burst accounts, consumer restarted mid-burst) | 0 of 60 velocity alerts, silently |
| Restart with state recovery | 60 of 60 alerts, 0 on the slow control accounts |
| Held-out replay: 200,000 events, 201 fraud (first 200k rows after the validation/test boundary, step > 378) | precision 0.931, recall 0.811 |
| Offline test split (same model, same threshold) | precision 0.980, recall 0.755 |
| False-positive rate, streaming vs offline | 6.0e-5 vs 6.6e-5 |
| Dead-letter queue on the 200k replay | 641 events (0.32%), 0 of them fraud |
| Velocity rule on synthetic bursts | 60 of 60 expected alerts, 0 alerts on the slow control accounts |
| Scoring throughput, single-row vs batched (processor only) | 430 vs 29,000 events/s (67x), max score difference 0.0 |
| End-to-end backlog replay through Kafka (laptop, 3 Docker brokers) | 3,000 to 5,100 msg/s depending on the run (see below) |
| Decision latency at 500 msg/s, live | p50 74 ms (default config) |

The precision gap between streaming and offline is a base-rate effect (0.101% fraud in this slice vs 0.436% in the full test split): the false-positive rate and recall match, which is what the parity checks are meant to show. With 201 fraud cases the recall interval is wide (about 0.76 to 0.87). On a 50,000-event slice with only 17 fraud cases recall was 0.47 (8 of 17), which is too few cases to read anything into.

## Failure drills and recovery

| Drill | Setup | Measured result |
|---|---|---|
| Consumer crash + rebalance | 50,000 events, 2 consumers in one group, one hard-killed (`taskkill /F /T`) mid-run | Lag 0 afterwards. Survivor processed 44,500 events = 24,892 (its own partitions) + 19,608 (the dead consumer's partitions after its committed offsets): no event skipped. DLQ and alert totals equal the control run. |
| Restart state loss (before) | Burst accounts produced in two phases, consumer restarted in between, `--recovery-events 0` | 0 of 60 velocity alerts. No error, counters look normal. |
| Restart state recovery (after) | Same drill, `--recovery-events 10000` | 60 of 60 alerts; recovery replayed the 160 phase-1 events in 1.2 s; 0 alerts on the slow-account control. |

Limits of these drills: the kill landed on a commit boundary, so the at-least-once duplicate window (at most one batch of 500 events) was not exercised; recovery on a rebalance uses the same code path (`on_assign`) but was only drilled for restarts; the recovery window is a count of events per partition (default 10,000, about 7 PaySim hours), not event time.

Incident worth knowing: while another container stack was starting, the KRaft controller quorum re-elected leaders repeatedly (`No controller appears to be active`). Idempotent producers could not obtain a producer id and delivered 0 of 50,000 messages (the producer only reported this after its 2-minute delivery timeout). A rolling broker restart fixed it. Pre-flight check before drills: `kafka-metadata-quorum.sh --bootstrap-server kafka-1:19092 describe --status`. The cause is inferred from timing, not proven.

## Latency (live, 500 msg/s, 3 brokers, acks=all)

Decision latency = Kafka message timestamp -> decision (excludes publishing the alert, which adds 9 to 21 ms). "Live only" excludes messages created before the consumer's first fetch. One run per config (n about 25,000 to 29,000).

| Config | p50 | p95 | p99 | max | per batch: poll / process / output |
|---|---|---|---|---|---|
| batch 500, poll 0.2 s | 199 ms | 795 | 1490 | 1858 | 199 / 31 / 21 ms |
| batch 100, poll 0.05 s | 59 ms | 112 | 436 | 950 | 50 / 4 / 9 ms |
| batch 500, poll 0.05 s (default) | 74 ms | 769 | 912 | 942 | 53 / 8 / 11 ms |

At low rates the poll timeout dominates latency: `consume()` waits the full timeout when the batch does not fill. Lowering it cut p50 by 2.7x with identical outputs. The p95 gap between configs is unexplained (single runs on a Windows laptop), so only the p50 effect is claimed. Latency of a backlog replay is meaningless (it measures how old the messages are) and is not reported.

Backlog throughput: the 200,000-event replay ran at about 3,000 msg/s in the latest run (per 500-event batch: process 43 ms, flush + synchronous commit 97 ms), against about 4,700 to 5,100 msg/s in an earlier run. Outputs were identical. The difference was not investigated further; the output stage (flush + commit) is the largest cost and the place to look first.

## Findings worth knowing

- The deployed model ignores `velocity_*`, `geo_anomaly_flag` and `new_device_flag`; most of its PR-AUC (0.981) comes from PaySim's simulator pattern (balance features). Dropping balance features collapses it (see FraudSentinel README).
- PaySim accounts almost never repeat (49,427 distinct `nameOrig` in 50,000 events), so a per-account velocity rule can only be validated on synthetic bursts, not on real traffic.
- FraudSentinel's injected duplicates receive a **new** `event_id`, so `event_id` dedup does not catch them. A true replay of the same `event_id` is caught (8,966 of 8,966 in a test).
- Row-by-row XGBoost scoring spent 97% of consumer time in `scorer.score` (2.2 ms per event, mostly per-call overhead). Batching removed it without changing a single score.
- Stateful consumers fail silently: without recovery, a restart produced no error and no warning, yet every velocity alert disappeared.

## Training/serving parity

`tests/` guard that serving matches training: velocity window definition (prior events only, `t >= event_time - window`), golden-file score parity against the training-time scorer (tolerance 1e-6), cleaning rules, batch-vs-single equivalence, and the recovery replay (rebuilds only the processed window, leaves live counters alone). Run `pytest -q` (51 tests pass; 4 more Postgres sink tests run when `FRAUDSTREAM_TEST_DSN` points at a Postgres, see the test file).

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

Consumer flags worth knowing: `--batch` (default 500), `--poll-timeout` (default 0.05 s), `--recovery-events` (default 10,000, 0 = cold start), `--velocity-rule` (default 5).

Other scripts: `scripts/burst.py` (synthetic velocity test; `--event-from/--event-to` for the restart drill), `scripts/check_dups.py` (duplicates/loss between a drill run and a control run), `scripts/latency_run.ps1` (live latency run with fresh topics), `scripts/bench_processor.py` (Kafka-free throughput and parity benchmark), `scripts/find_test_start.py` (locate the test split in the CSV), `scripts/make_golden.py` (regenerate the golden score file).

## Demo: the whole stack in one command

Needs only Docker Desktop (no dataset). Brings up 3 Kafka brokers, topic creation, Schema Registry, Postgres, Prometheus, Grafana and the two application containers.

```powershell
docker compose --profile app up -d --build
docker compose ps                      # kafka-init exits 0; everything else Up

# live synthetic traffic, Avro through the registry: normal payments, large drains (model alerts),
# velocity bursts (rule alerts) and malformed rows (dead letters)
pip install -r requirements.txt
python scripts\demo_traffic.py --seconds 120 --rate 200
```

Watch: Grafana http://localhost:3000 (FraudStream dashboard), Prometheus http://localhost:9090, Schema Registry http://localhost:8081/subjects. Then look at the data:

```powershell
docker exec postgres psql -U fraud -d fraudstream -c "SELECT reasons, count(*) FROM fraud_alerts GROUP BY 1 ORDER BY 2 DESC"
docker exec postgres psql -U fraud -d fraudstream -c "SELECT reason, count(*) FROM dead_letters GROUP BY 1"
```

Failure demo while traffic runs: `docker stop kafka-3` (writes continue, 2 of 3 in sync), `docker compose kill consumer` then `docker compose start consumer` (the log shows `[recovery] ... replayed N events`, lag in Grafana rises and drains back to 0), `docker start kafka-3`. Stopping two brokers stalls writes by design (`min.insync.replicas=2`).

`python scripts\demo_traffic.py --dry-run` shows what the pipeline decides without Kafka. `tests/test_demo_traffic.py` fails if the demo stops triggering model alerts, velocity alerts and dead letters.

## Known limitations

- Delivery is at-least-once with idempotent producers; Kafka transactions (exactly-once) are not used. Downstream consumers of `fraud-alerts` must dedupe on `event_id`.
- Per-key event-time order is assumed; the 2% injected out-of-order events are not yet evaluated.
- Recovery window is a count of events, not event time; recovery was drilled for restarts, not for a live rebalance with state-sensitive data.
- Everything ran on one laptop with Docker; throughput and latency numbers are not cluster benchmarks and vary between runs.
- The velocity-rule threshold (5 events in 5 minutes) is a placeholder, not calibrated on real data.
- The producer reports a total delivery failure only after its delivery timeout (no fail-fast yet).
- Stage 4 (Avro/Schema Registry, Postgres sink, Prometheus/Grafana, compose stack) was unit-tested (serde with an in-process registry, sink against a real Postgres, metrics endpoint) but its Docker stack and the end-to-end demo are not yet covered by a recorded drill or an automated test. Alerts are stored, but nothing blocks or holds a transaction; the Postgres table is where a case-management tool would start.
- The Grafana latency panel includes backlog age after a restart; read it as live latency only when lag is near 0. Alert and DLQ rates in the demo come from synthetic traffic and say nothing about real fraud rates.

## Roadmap

Duplicate-window and rebalance drills with data, producer fail-fast, event-time handling with out-of-order data, retraining with velocity features, case-management/blocking integration, optional exactly-once comparison.