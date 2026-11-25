"""Confluent-framed Avro with a cached schema (M05: fastavro, schemaless reader).

A message is `0x00`, a 4-byte big-endian schema id, then the Avro binary body. The decoder fetches
the WRITER schema for an id once and resolves it against the READER schema from `contracts/`, so a
writer on an older BACKWARD-compatible schema is still read. The registry is any object with
`register(subject, schema_str) -> id` and `get(id) -> schema_str` (`ConfluentRegistry` below).
"""

from __future__ import annotations

import io
import json
import struct
from typing import Any

import fastavro


class NotFramed(ValueError):
    """The bytes do not start with the Confluent magic byte and a schema id."""


class Encoder:
    def __init__(self, registry: Any, subject: str, schema: dict[str, Any]) -> None:
        self._schema = fastavro.parse_schema(schema)
        self._id = registry.register(subject, json.dumps(schema))
        self._header = b"\x00" + struct.pack(">I", self._id)

    def encode(self, record: dict[str, Any]) -> bytes:
        buf = io.BytesIO()
        buf.write(self._header)
        fastavro.schemaless_writer(buf, self._schema, record)
        return buf.getvalue()


class Decoder:
    def __init__(self, registry: Any, reader_schema: dict[str, Any]) -> None:
        self._registry = registry
        self._reader = fastavro.parse_schema(reader_schema)
        self._writers: dict[int, Any] = {}

    def decode(self, raw: bytes) -> dict[str, Any]:
        if len(raw) < 5 or raw[0] != 0:
            raise NotFramed("not a Confluent-framed Avro message")
        schema_id = struct.unpack(">I", raw[1:5])[0]
        writer = self._writers.get(schema_id)
        if writer is None:
            writer = self._writers[schema_id] = fastavro.parse_schema(
                json.loads(self._registry.get(schema_id))
            )
        return fastavro.schemaless_reader(io.BytesIO(raw[5:]), writer, self._reader)


class ConfluentRegistry:
    """The adapter over `confluent_kafka.schema_registry.SchemaRegistryClient`."""

    def __init__(self, url: str) -> None:
        from confluent_kafka.schema_registry import SchemaRegistryClient

        self._client = SchemaRegistryClient({"url": url})

    def register(self, subject: str, schema_str: str) -> int:
        from confluent_kafka.schema_registry import Schema

        return int(self._client.register_schema(subject, Schema(schema_str, "AVRO")))

    def get(self, schema_id: int) -> str:
        return str(self._client.get_schema(schema_id).schema_str)
