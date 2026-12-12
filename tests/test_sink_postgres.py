"""Postgres sink: idempotent writes. Needs a real Postgres: set FRAUDSTREAM_TEST_DSN, else skipped.
   e.g.  docker run -d -p 5432:5432 -e POSTGRES_PASSWORD=fraud -e POSTGRES_USER=fraud -e POSTGRES_DB=fraudstream postgres:16
         $env:FRAUDSTREAM_TEST_DSN="postgresql://fraud:fraud@localhost:5432/fraudstream"
"""
import json
import os

import pytest

from sink_postgres import DDL, alert_row, dlq_row, write_batch

DSN = os.environ.get("FRAUDSTREAM_TEST_DSN")
pytestmark = pytest.mark.skipif(not DSN, reason="FRAUDSTREAM_TEST_DSN not set")

ALERT = {"event_id": "E1", "nameOrig": "C1", "event_time": "2023-01-17T16:00:00", "type": "TRANSFER",
         "amount": 500.0, "score": 0.9999, "velocity_5min": 0, "velocity_1h": 2, "reasons": ["ml_score"]}


@pytest.fixture()
def conn():
    import psycopg
    c = psycopg.connect(DSN, autocommit=True)
    c.execute("DROP VIEW IF EXISTS alerts_per_hour; DROP TABLE IF EXISTS fraud_alerts, dead_letters")
    c.execute(DDL)
    yield c
    c.close()


def _alert(offset, **over):
    r = {**ALERT, **over}
    return alert_row("fraud-alerts", 0, offset, b"C1", json.dumps(r).encode(), "1")


def test_replayed_batch_creates_no_second_row(conn):
    batch = [_alert(0), _alert(1, event_id="E2", reasons=["velocity_5min>=5"])]
    assert write_batch(conn, batch, []) == (2, 0)
    assert write_batch(conn, batch, []) == (0, 0)             # same batch read again after a crash
    assert conn.execute("SELECT count(*) FROM fraud_alerts").fetchone()[0] == 2


def test_alert_without_event_id_is_keyed_by_position(conn):
    a = alert_row("fraud-alerts", 3, 41, b"C9", json.dumps({**ALERT, "event_id": None}).encode(), None)
    assert a[0] == "fraud-alerts:3:41"
    assert write_batch(conn, [a], []) == (1, 0)
    assert write_batch(conn, [a], []) == (0, 0)


def test_dead_letters_and_hourly_view(conn):
    d = dlq_row("transactions.dlq", 1, 7, b"C2",
                json.dumps({"reason": "negative_amount", "original": {"amount": -5}}).encode(), "0")
    assert write_batch(conn, [_alert(0), _alert(1, event_id="E2", reasons=["velocity_5min>=5"])], [d]) == (2, 1)
    assert write_batch(conn, [], [d]) == (0, 0)
    assert conn.execute("SELECT reason FROM dead_letters").fetchone()[0] == "negative_amount"
    hour, alerts, by_model, by_velocity = conn.execute("SELECT * FROM alerts_per_hour").fetchone()
    assert (alerts, by_model, by_velocity) == (2, 1, 1)


def test_row_builders_do_not_need_a_database():
    a = _alert(5)
    assert a[0] == "E1" and a[9] == ["ml_score"] and a[10] == "1"
    bad = dlq_row("transactions.dlq", 0, 1, None, b"\xff not json", None)
    assert bad[0] == "transactions.dlq:0:1" and bad[1] == "unparseable"
