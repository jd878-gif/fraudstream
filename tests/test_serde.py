"""Avro + Schema Registry: round trip, mixed JSON/Avro topic, error classes (fake in-process registry)."""
import json
import threading
from http.server import BaseHTTPRequestHandler, HTTPServer

import pytest

from events import to_message
from serde import AvroCodec, SchemaRegistry, SchemaRegistryError, decode_value


class FakeRegistry(BaseHTTPRequestHandler):
    schemas: dict = {}
    configs: dict = {}

    def log_message(self, *a):
        pass

    def _send(self, obj, code=200):
        body = json.dumps(obj).encode()
        self.send_response(code)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def _body(self):
        return json.loads(self.rfile.read(int(self.headers.get("Content-Length", 0))))

    def do_POST(self):                       # /subjects/<s>/versions
        schema = self._body()["schema"]
        for i, s in self.schemas.items():
            if s == schema:
                return self._send({"id": i})
        i = len(self.schemas) + 1
        self.schemas[i] = schema
        self._send({"id": i})

    def do_PUT(self):                        # /config/<s>
        self.configs[self.path] = self._body()
        self._send({})

    def do_GET(self):                        # /schemas/ids/<id>
        i = int(self.path.rsplit("/", 1)[1])
        self._send({"schema": self.schemas[i]}) if i in self.schemas else self._send({}, 404)


@pytest.fixture()
def codec():
    FakeRegistry.schemas, FakeRegistry.configs = {}, {}
    srv = HTTPServer(("127.0.0.1", 0), FakeRegistry)
    threading.Thread(target=srv.serve_forever, daemon=True).start()
    yield AvroCodec(SchemaRegistry(f"http://127.0.0.1:{srv.server_port}"))
    srv.shutdown()


RECORD = {
    "event_id": "E1", "event_time": "2023-01-01T00:00:00", "arrival_time": "2023-01-01T00:00:01",
    "step": 400.0, "type": "PAYMENT", "amount": 50, "nameOrig": "C1",
    "oldbalanceOrg": 1000.0, "newbalanceOrig": 950.0, "nameDest": "M1",
    "oldbalanceDest": 0.0, "newbalanceDest": 0.0,
    "geo_anomaly_flag": 0.0, "new_device_flag": 1, "merchant_risk_score": 0.1,
}


def test_round_trip_matches_json_payload(codec):
    value = json.loads(to_message(RECORD).value)
    raw = codec.encode(value)
    assert raw[0] == 0                                       # Confluent magic byte
    back = decode_value(raw, codec)
    assert back["event_id"] == "E1" and back["amount"] == 50.0 and back["step"] == 400
    assert {k: v for k, v in back.items()} == {**value, "step": 400, "geo_anomaly_flag": 0,
                                               "new_device_flag": 1, "amount": 50.0}


def test_schema_registered_once_with_backward_compatibility(codec):
    value = json.loads(to_message(RECORD).value)
    codec.encode(value)
    codec.encode(value)
    assert len(FakeRegistry.schemas) == 1
    assert FakeRegistry.configs["/config/transactions-value"] == {"compatibility": "BACKWARD"}


def test_json_and_avro_messages_share_one_decoder(codec):
    value = json.loads(to_message(RECORD).value)
    assert decode_value(json.dumps(value).encode(), codec)["nameOrig"] == "C1"
    assert decode_value(json.dumps(value).encode(), None)["nameOrig"] == "C1"   # JSON needs no registry


def test_label_is_not_part_of_the_schema(codec):
    names = {f["name"] for f in json.loads(codec.schema_str)["fields"]}
    assert not names & {"isFraud", "label"}


def test_missing_fields_become_null(codec):
    back = decode_value(codec.encode({"event_id": "E2", "nameOrig": None}), codec)
    assert back["event_id"] == "E2" and back["nameOrig"] is None and back["amount"] is None


def test_contract_violation_is_a_value_error(codec):
    with pytest.raises(ValueError):
        codec.encode({"step": 1.5})                          # not an integer
    with pytest.raises((ValueError, TypeError)):
        codec.encode({"amount": "abc"})


def test_corrupt_avro_is_data_error_registry_down_is_infrastructure_error(codec):
    good = codec.encode(json.loads(to_message(RECORD).value))
    with pytest.raises(ValueError):
        decode_value(good[:8], codec)                        # truncated body
    dead = AvroCodec(SchemaRegistry("http://127.0.0.1:9", timeout=0.5))
    with pytest.raises(SchemaRegistryError):
        decode_value(good, dead)                             # unknown schema id, registry unreachable
    with pytest.raises(SchemaRegistryError):
        decode_value(good, None)                             # Avro but no registry configured
