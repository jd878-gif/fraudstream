import json
import math

import numpy as np

from events import VALUE_FIELDS, to_message
from producer import producer_config

REC = {
    "event_id": "EVT-1", "event_time": "2023-01-01T05:00:00", "arrival_time": "2023-01-01T05:00:09",
    "step": np.int64(5), "type": "TRANSFER", "amount": np.float64(181.0),
    "nameOrig": "C123", "oldbalanceOrg": 181.0, "newbalanceOrig": 0.0,
    "nameDest": "M9", "oldbalanceDest": 0.0, "newbalanceDest": 0.0,
    "geo_anomaly_flag": 0, "new_device_flag": 1, "merchant_risk_score": float("nan"),
    "isFraud": 1, "transaction_velocity_5min": 3, "transaction_velocity_1hour": 4,
    "customer_lifetime_transactions": 9, "days_since_last_transaction": 1.5,
    "chargeback_status": "Filed", "duplicate_event_flag": 0,
}


def test_key_is_the_account_and_value_is_valid_json():
    m = to_message(REC)
    assert m.key == b"C123"
    value = json.loads(m.value)                       # NaN would make this invalid JSON
    assert set(value) == set(VALUE_FIELDS)
    assert value["merchant_risk_score"] is None and value["step"] == 5


def test_label_and_precomputed_fields_stay_out_of_the_value():
    value = json.loads(to_message(REC).value)
    for banned in ("isFraud", "transaction_velocity_5min", "transaction_velocity_1hour",
                   "customer_lifetime_transactions", "days_since_last_transaction",
                   "chargeback_status", "duplicate_event_flag"):
        assert banned not in value


def test_label_travels_in_a_header_only():
    assert to_message(REC).headers == [("label", b"1")]
    assert to_message({**REC, "isFraud": None}).headers == []


def test_missing_account_gives_null_key_not_a_crash():
    assert to_message({**REC, "nameOrig": float("nan")}).key is None


def test_producer_is_configured_for_durability():
    c = producer_config()
    assert c["acks"] == "all" and c["enable.idempotence"] is True
    assert c["partitioner"] == "murmur2_random"