"""Shared wire format for the Kafka relay (server + client)."""

import json
import struct

HEADER_FMT = ">II"  # header_len, value_len
HEADER_SIZE = struct.calcsize(HEADER_FMT)


def pack_frame(topic: str, value: bytes) -> bytes:
    """Encode a (topic, raw message bytes) pair into a length-prefixed frame."""
    header = json.dumps({"topic": topic}).encode("utf-8")
    return struct.pack(HEADER_FMT, len(header), len(value)) + header + value
