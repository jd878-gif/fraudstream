import socket

from metrics import Metrics


def test_disabled_metrics_are_noops():
    m = Metrics(0)
    m.outcome("alert", ["ml_score"])
    m.dlq_reason("invalid_json")
    m.decision_latency(0.05)
    m.batch_stages(0.1, 0.1, 0.1)
    m.update_lag(object())                  # must not touch the consumer
    assert not m.enabled


def test_enabled_metrics_are_served():
    import urllib.request
    s = socket.socket(); s.bind(("127.0.0.1", 0)); port = s.getsockname()[1]; s.close()
    m = Metrics(port)
    m.outcome("alert", ["ml_score", "velocity_5min>=5"])
    m.outcome("dlq", ["negative_amount"])
    m.decision_latency(0.07)
    text = urllib.request.urlopen(f"http://127.0.0.1:{port}/metrics").read().decode()
    assert 'fraudstream_alerts_total{reason="velocity"} 1.0' in text
    assert 'fraudstream_alerts_total{reason="ml_score"} 1.0' in text
    assert 'fraudstream_dlq_total{reason="negative_amount"} 1.0' in text
    assert "fraudstream_decision_latency_seconds_count 1.0" in text
