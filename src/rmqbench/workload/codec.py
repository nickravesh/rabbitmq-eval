"""Binary message header codec (36-byte big-endian struct) and payload padding."""

from __future__ import annotations

import random
import struct
import zlib
from typing import NamedTuple

HEADER = struct.Struct(">4sBBHQQQI")
HEADER_SIZE = 36
MAGIC = b"RMQB"
VERSION = 1


class Header(NamedTuple):
    """Decoded message header representation (36-byte binary header)."""

    magic: bytes
    version: int
    flags: int
    producer_id: int
    seq: int
    t_send_ns: int
    t_intended_ns: int
    run_tag: int


def make_padding(size_bytes: int, seed: int = 0) -> bytes:
    """Create deterministic payload padding up to total size_bytes.

    Minimum size_bytes is 64 (36-byte header + 28 bytes padding).
    """
    if size_bytes < 64:
        raise ValueError(f"size_bytes ({size_bytes}) must be >= 64")
    pad_len = size_bytes - HEADER_SIZE
    rng = random.Random(seed)
    return rng.randbytes(pad_len)


def run_tag_of(run_id: str) -> int:
    """Derive deterministic uint32 run_tag from run_id string using CRC32."""
    return zlib.crc32(run_id.encode("utf-8")) & 0xFFFFFFFF


def encode(
    padding: bytes,
    run_tag: int,
    producer_id: int,
    seq: int,
    t_send_ns: int,
    t_intended_ns: int,
    flags: int = 0,
) -> bytes:
    """Pack 36-byte header and append padding payload."""
    header_bytes = HEADER.pack(
        MAGIC,
        VERSION,
        flags,
        producer_id,
        seq,
        t_send_ns,
        t_intended_ns,
        run_tag,
    )
    return header_bytes + padding


def decode(data: bytes) -> Header:
    """Unpack 36-byte header from message body bytes.

    Raises ValueError on short body, bad magic, or invalid version.
    """
    if len(data) < HEADER_SIZE:
        raise ValueError(f"Short body: length {len(data)} < {HEADER_SIZE}")
    magic, version, flags, producer_id, seq, t_send_ns, t_intended_ns, run_tag = (
        HEADER.unpack_from(data, 0)
    )
    if magic != MAGIC:
        raise ValueError(f"Invalid magic: {magic!r}")
    if version != VERSION:
        raise ValueError(f"Unsupported version: {version}")
    return Header(
        magic=magic,
        version=version,
        flags=flags,
        producer_id=producer_id,
        seq=seq,
        t_send_ns=t_send_ns,
        t_intended_ns=t_intended_ns,
        run_tag=run_tag,
    )
