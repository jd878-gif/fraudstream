"""
serde.py
========
Avro + Schema Registry for the transactions topic, plus one decoder that accepts BOTH formats.

Wire format (Confluent): 0x00 | schema id (4 bytes, big-endian) | Avro binary.
JSON messages start with '{' (0x7B), so the first byte tells the two apart. That is what lets
old JSON messages and new Avro messages live in the same topic (rolling migration) and keeps
the failure drills that used JSON working unchanged.

Rules:
  * Registry unreachable  -> SchemaRegistryError (NOT a data error). The consumer stops without
    committing; it must never push good events to the DLQ just because the registry is down.
  * Bytes that do not decode -> ValueError family -> DLQ.
"""
from __future__ import annotations

import io
import json
import struct
import urllib.error
import urllib.request
from pathlib import Path

import fastavro

MAGIC = 0
DEFAULT_REGISTRY = "http://localhost:8081"
DEFAULT_SCHEMA = Path(__file__).resolve().parent.parent / "schemas" / "transaction.avsc"
SUBJECT = "transactions-value"

_LONG_FIELDS = ("step", "geo_anomaly_flag", "new_device_flag")
_DOUBLE_FIELDS = ("amount", "oldbalanceOrg", "newbalanceOrig", "oldbalanceDest",
                  "newbalanceDest", "merchant_risk_score")


class SchemaRegistryError(RuntimeError):
    """Registry could not be reached or refused the request (an infrastructure problem)."""


class SchemaRegistry:
    def __init__(self, url: str = DEFAULT_REGISTRY, timeout: float = 5.0):
        self.url = url.rstrip("/")
        self.timeout = timeout
        self._by_id: dict[int, dict] = {}

    def _call(self, method: str, path: str, body: dict | None = None) -> dict:
        data = None if body is None else json.dumps(body).encode()
        req = urllib.request.Request(
            self.url + path, data=data, method=method,
            headers={"Content-Type": "application/vnd.schemaregistry.v1+json"})
        try:
            with urllib.request.urlopen(req, timeout=self.timeout) as r:
                return json.loads(r.read())
        except (urllib.error.URLError, TimeoutError, OSError) as e:
            raise SchemaRegistryError(f"schema registry {self.url}: {e}") from e

    def register(self, subject: str, schema_str: str) -> int:
        out = self._call("POST", f"/subjects/{subject}/versions", {"schema": schema_str})
        return int(out["id"])

    def schema(self, schema_id: int) -> dict:
        if schema_id not in self._by_id:
            out = self._call("GET", f"/schemas/ids/{schema_id}")
            self._by_id[schema_id] = fastavro.parse_schema(json.loads(out["schema"]))
        return self._by_id[schema_id]

    def set_compatibility(self, subject: str, level: str = "BACKWARD") -> None:
        self._call("PUT", f"/config/{subject}", {"compatibility": level})


class AvroCodec:
    def __init__(self, registry: SchemaRegistry, schema_path: Path = DEFAULT_SCHEMA,
                 subject: str = SUBJECT):
        self.registry = registry
        self.subject = subject
        self.schema_str = Path(schema_path).read_text(encoding="utf-8")
        self.writer_schema = fastavro.parse_schema(json.loads(self.schema_str))
        self._schema_id: int | None = None

    @property
    def schema_id(self) -> int:
        if self._schema_id is None:                     # registered once, lazily
            self.registry.set_compatibility(self.subject, "BACKWARD")
            self._schema_id = self.registry.register(self.subject, self.schema_str)
            self.registry._by_id[self._schema_id] = self.writer_schema
        return self._schema_id

    @staticmethod
    def coerce(record: dict) -> dict:
        """Numpy/NaN-free python values matching the schema types. Raises ValueError/TypeError
        when a field cannot honour the contract (the caller decides what to do with the row)."""
        out = dict(record)
        for f in _LONG_FIELDS:
            if out.get(f) is not None:
                v = out[f]
                if isinstance(v, bool) or int(v) != v:
                    raise ValueError(f"{f}={v!r} is not an integer")
                out[f] = int(v)
        for f in _DOUBLE_FIELDS:
            if out.get(f) is not None:
                out[f] = float(out[f])
        return out

    def encode(self, record: dict) -> bytes:
        rec = self.coerce(record)
        buf = io.BytesIO()
        buf.write(struct.pack(">bI", MAGIC, self.schema_id))
        fastavro.schemaless_writer(buf, self.writer_schema, rec)
        return buf.getvalue()

    def decode(self, raw: bytes) -> dict:
        if len(raw) < 5 or raw[0] != MAGIC:
            raise ValueError("not a Confluent Avro message")
        (schema_id,) = struct.unpack(">I", raw[1:5])
        writer = self.registry.schema(schema_id)        # may raise SchemaRegistryError
        return fastavro.schemaless_reader(io.BytesIO(raw[5:]), writer, self.writer_schema)


def decode_value(raw: bytes | None, codec: AvroCodec | None):
    """JSON or Avro -> dict. ValueError/TypeError/EOFError = bad data; SchemaRegistryError = infra."""
    if raw is None:
        raise ValueError("empty value")
    if raw[:1] == b"\x00":
        if codec is None:
            raise SchemaRegistryError("Avro message received but no --schema-registry configured")
        try:
            return codec.decode(raw)
        except SchemaRegistryError:
            raise
        except Exception as e:                          # truncated / corrupt Avro
            raise ValueError(f"undecodable avro: {e}") from e
    return json.loads(raw)
