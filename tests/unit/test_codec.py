"""Unit tests for binary header codec (K1-K3) per §7.1."""

import pytest
from rmqbench.workload.codec import (
    HEADER,
    HEADER_SIZE,
    MAGIC,
    VERSION,
    Header,
    decode,
    encode,
    make_padding,
    run_tag_of,
)


def test_k1_extreme_values_roundtrip():
    """K1: encode/decode round trip with all fields at extreme values."""
    assert HEADER.size == 36
    assert HEADER_SIZE == 36

    max_u16 = (1 << 16) - 1
    max_u64 = (1 << 64) - 1
    max_u32 = (1 << 32) - 1

    run_tag = max_u32
    producer_id = max_u16
    seq = max_u64
    t_send_ns = max_u64
    t_intended_ns = max_u64

    padding = make_padding(128, seed=42)
    assert len(padding) == 128 - 36

    encoded = encode(
        padding=padding,
        run_tag=run_tag,
        producer_id=producer_id,
        seq=seq,
        t_send_ns=t_send_ns,
        t_intended_ns=t_intended_ns,
    )
    assert len(encoded) == 128

    header = decode(encoded)
    assert isinstance(header, Header)
    assert header.run_tag == run_tag
    assert header.producer_id == producer_id
    assert header.seq == seq
    assert header.t_send_ns == t_send_ns
    assert header.t_intended_ns == t_intended_ns


def test_k2_invalid_inputs_raise_value_error():
    """K2: bad magic, short body, version != 1 raise ValueError."""
    padding = make_padding(64, seed=1)
    valid_body = encode(
        padding=padding,
        run_tag=1234,
        producer_id=0,
        seq=1,
        t_send_ns=1000,
        t_intended_ns=1000,
    )

    # 1. Bad magic
    bad_magic_body = b"NOPE" + valid_body[4:]
    with pytest.raises(ValueError, match="[Mm]agic"):
        decode(bad_magic_body)

    # 2. Short body (< 36 bytes)
    short_body = valid_body[:35]
    with pytest.raises(ValueError, match="[Ss]hort|length|size"):
        decode(short_body)

    # Empty body
    with pytest.raises(ValueError):
        decode(b"")

    # 3. Bad version (e.g. version 2)
    bad_version_body = valid_body[:4] + bytes([2]) + valid_body[5:]
    with pytest.raises(ValueError, match="[Vv]ersion"):
        decode(bad_version_body)


def test_k3_padding_constraints():
    """K3: make_padding(63) raises ValueError (minimum size 64)."""
    with pytest.raises(ValueError, match="64"):
        make_padding(63, seed=1)

    with pytest.raises(ValueError):
        make_padding(0, seed=1)

    # Valid padding at exact boundary (64 bytes total -> 28 bytes padding)
    pad64 = make_padding(64, seed=10)
    assert len(pad64) == 28

    # Determinism: same seed produces identical bytes
    assert make_padding(128, seed=99) == make_padding(128, seed=99)

    # Different seeds produce different bytes
    assert make_padding(128, seed=1) != make_padding(128, seed=2)
