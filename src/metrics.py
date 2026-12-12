"""
metrics.py
==========
Prometheus metrics for the scorer. Disabled (every method is a no-op) unless a port is given,
so tests and the failure drills run exactly as before.

What an on-call engineer needs to see:
  fraudstream_processed_total              events handled (alerts + passes + DLQ)
  fraudstream_alerts_total{reason}         alerts by cause (ml_score / velocity)
  fraudstream_dlq_total{reason}            dead-lettered events by reason
  fraudstream_decision_latency_seconds     Kafka message timestamp -> decision
  fraudstream_batch_seconds{stage}         poll / process / output(flush+commit) per batch
  fraudstream_consumer_lag{partition}      high watermark - current position
Note: during a backlog catch-up, latency includes the time events waited in the topic.
"""
from __future__ import annotations

import time

try:
    from prometheus_client import Counter, Gauge, Histogram, start_http_server
except ImportError:                                    # metrics are optional
    Counter = Gauge = Histogram = start_http_server = None


class Metrics:
    def __init__(self, port: int = 0):
        self.enabled = bool(port) and start_http_server is not None
        self._last_lag = 0.0
        if not self.enabled:
            return
        self.processed = Counter("fraudstream_processed_total", "Events handled")
        self.alerts = Counter("fraudstream_alerts_total", "Alerts raised", ["reason"])
        self.dlq = Counter("fraudstream_dlq_total", "Dead-lettered events", ["reason"])
        self.latency = Histogram(
            "fraudstream_decision_latency_seconds", "Message timestamp to decision",
            buckets=(.01, .025, .05, .1, .25, .5, 1, 2.5, 5, 10, 30))
        self.stage = Histogram(
            "fraudstream_batch_seconds", "Seconds per batch stage", ["stage"],
            buckets=(.005, .01, .025, .05, .1, .25, .5, 1, 2.5))
        self.lag = Gauge("fraudstream_consumer_lag", "Messages behind the log end", ["partition"])
        start_http_server(port)

    def outcome(self, kind: str, reasons: list[str]) -> None:
        if not self.enabled:
            return
        self.processed.inc()
        if kind == "alert":
            for r in reasons:
                self.alerts.labels("velocity" if r.startswith("velocity") else r).inc()
        elif kind == "dlq":
            for r in reasons:
                self.dlq.labels(r).inc()

    def dlq_reason(self, reason: str) -> None:        # events dead-lettered before processing
        if self.enabled:
            self.processed.inc()
            self.dlq.labels(reason).inc()

    def decision_latency(self, seconds: float) -> None:
        if self.enabled:
            self.latency.observe(seconds)

    def batch_stages(self, poll: float, proc: float, out: float) -> None:
        if self.enabled:
            self.stage.labels("poll").observe(poll)
            self.stage.labels("process").observe(proc)
            self.stage.labels("output").observe(out)

    def update_lag(self, consumer, every: float = 5.0) -> None:
        """Lag per assigned partition; one broker round-trip per partition, so rate-limited."""
        if not self.enabled or time.time() - self._last_lag < every:
            return
        self._last_lag = time.time()
        try:
            for tp in consumer.position(consumer.assignment()):
                if tp.offset < 0:
                    continue
                _lo, hi = consumer.get_watermark_offsets(tp, timeout=2.0)
                self.lag.labels(str(tp.partition)).set(max(hi - tp.offset, 0))
        except Exception:
            pass                                       # monitoring must never break scoring
