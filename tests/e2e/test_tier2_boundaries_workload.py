"""Tier 2 Boundary Value Analysis (BVA) for Workload: Codec, Sizes, and Pacing."""

from __future__ import annotations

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
from rmqbench.workload.pacing import Pacer, RateProfile

pytestmark = pytest.mark.e2e


def test_bva_payload_size_exact_minimum_64() -> None:
    """BVA: Exactly 64 bytes total payload produces 28 bytes padding (valid boundary)."""
    pad = make_padding(64, seed=1)
    assert len(pad) == 28
    enc = encode(pad, 1, 0, 0, 0, 0)
    assert len(enc) == 64
    hdr = decode(enc)
    assert hdr.seq == 0


def test_bva_payload_size_below_minimum_63() -> None:
    """BVA: Exactly 63 bytes (boundary - 1) raises ValueError."""
    with pytest.raises(ValueError):
        make_padding(63)


def test_bva_payload_size_zero() -> None:
    """BVA: Size 0 raises ValueError."""
    with pytest.raises(ValueError):
        make_padding(0)


def test_bva_payload_size_negative() -> None:
    """BVA: Negative size raises ValueError."""
    with pytest.raises(ValueError):
        make_padding(-1)


def test_bva_payload_size_1mb() -> None:
    """BVA: Large payload size 1MB (1,048,576 bytes) round trips correctly."""
    size = 1024 * 1024
    pad = make_padding(size, seed=99)
    assert len(pad) == size - HEADER_SIZE
    enc = encode(pad, 1234, 1, 999, 100, 100)
    assert len(enc) == size
    hdr = decode(enc)
    assert hdr.run_tag == 1234


def test_bva_seq_min_zero() -> None:
    """BVA: seq = 0 (uint64 min) packs and unpacks accurately."""
    pad = make_padding(64)
    enc = encode(pad, 1, 0, 0, 100, 100)
    hdr = decode(enc)
    assert hdr.seq == 0


def test_bva_seq_one() -> None:
    """BVA: seq = 1 packs and unpacks accurately."""
    pad = make_padding(64)
    enc = encode(pad, 1, 0, 1, 100, 100)
    hdr = decode(enc)
    assert hdr.seq == 1


def test_bva_seq_max_uint64() -> None:
    """BVA: seq = 2^64 - 1 (uint64 max) packs and unpacks accurately."""
    max_u64 = (1 << 64) - 1
    pad = make_padding(64)
    enc = encode(pad, 1, 0, max_u64, 100, 100)
    hdr = decode(enc)
    assert hdr.seq == max_u64


def test_bva_producer_id_zero() -> None:
    """BVA: producer_id = 0 (uint16 min)."""
    pad = make_padding(64)
    enc = encode(pad, 1, 0, 10, 100, 100)
    hdr = decode(enc)
    assert hdr.producer_id == 0


def test_bva_producer_id_max_uint16() -> None:
    """BVA: producer_id = 65535 (uint16 max)."""
    max_u16 = (1 << 16) - 1
    pad = make_padding(64)
    enc = encode(pad, 1, max_u16, 10, 100, 100)
    hdr = decode(enc)
    assert hdr.producer_id == max_u16


def test_bva_run_tag_zero() -> None:
    """BVA: run_tag = 0 (uint32 min)."""
    pad = make_padding(64)
    enc = encode(pad, 0, 0, 10, 100, 100)
    hdr = decode(enc)
    assert hdr.run_tag == 0


def test_bva_run_tag_max_uint32() -> None:
    """BVA: run_tag = 2^32 - 1 (uint32 max)."""
    max_u32 = (1 << 32) - 1
    pad = make_padding(64)
    enc = encode(pad, max_u32, 0, 10, 100, 100)
    hdr = decode(enc)
    assert hdr.run_tag == max_u32


def test_bva_t_send_ns_zero() -> None:
    """BVA: t_send_ns = 0."""
    pad = make_padding(64)
    enc = encode(pad, 1, 0, 10, 0, 100)
    hdr = decode(enc)
    assert hdr.t_send_ns == 0


def test_bva_t_send_ns_max_uint64() -> None:
    """BVA: t_send_ns = 2^64 - 1."""
    max_u64 = (1 << 64) - 1
    pad = make_padding(64)
    enc = encode(pad, 1, 0, 10, max_u64, 100)
    hdr = decode(enc)
    assert hdr.t_send_ns == max_u64


def test_bva_t_intended_ns_zero() -> None:
    """BVA: t_intended_ns = 0."""
    pad = make_padding(64)
    enc = encode(pad, 1, 0, 10, 100, 0)
    hdr = decode(enc)
    assert hdr.t_intended_ns == 0


def test_bva_t_intended_ns_max_uint64() -> None:
    """BVA: t_intended_ns = 2^64 - 1."""
    max_u64 = (1 << 64) - 1
    pad = make_padding(64)
    enc = encode(pad, 1, 0, 10, 100, max_u64)
    hdr = decode(enc)
    assert hdr.t_intended_ns == max_u64


def test_bva_flags_zero() -> None:
    """BVA: flags = 0."""
    pad = make_padding(64)
    enc = encode(pad, 1, 0, 10, 100, 100, flags=0)
    hdr = decode(enc)
    assert hdr.flags == 0


def test_bva_flags_max_uint8() -> None:
    """BVA: flags = 255 (uint8 max)."""
    pad = make_padding(64)
    enc = encode(pad, 1, 0, 10, 100, 100, flags=255)
    hdr = decode(enc)
    assert hdr.flags == 255


def test_bva_truncation_zero_bytes() -> None:
    """BVA: Empty bytes raises ValueError."""
    with pytest.raises(ValueError):
        decode(b"")


def test_bva_truncation_one_byte() -> None:
    """BVA: Single byte raises ValueError."""
    with pytest.raises(ValueError):
        decode(b"\x00")


def test_bva_truncation_35_bytes() -> None:
    """BVA: 35 bytes (HEADER_SIZE - 1) raises ValueError."""
    with pytest.raises(ValueError):
        decode(b"A" * 35)


def test_bva_corruption_magic_first_byte() -> None:
    """BVA: Corrupting first byte of magic b'RMQB' raises ValueError."""
    pad = make_padding(64)
    enc = encode(pad, 1, 0, 1, 100, 100)
    corrupted = b"X" + enc[1:]
    with pytest.raises(ValueError, match="[Mm]agic"):
        decode(corrupted)


def test_bva_corruption_magic_last_byte() -> None:
    """BVA: Corrupting 4th byte of magic raises ValueError."""
    pad = make_padding(64)
    enc = encode(pad, 1, 0, 1, 100, 100)
    corrupted = enc[:3] + b"Z" + enc[4:]
    with pytest.raises(ValueError, match="[Mm]agic"):
        decode(corrupted)


def test_bva_corruption_version_zero() -> None:
    """BVA: version = 0 raises ValueError."""
    pad = make_padding(64)
    enc = encode(pad, 1, 0, 1, 100, 100)
    corrupted = enc[:4] + bytes([0]) + enc[5:]
    with pytest.raises(ValueError, match="[Vv]ersion"):
        decode(corrupted)


def test_bva_corruption_version_255() -> None:
    """BVA: version = 255 raises ValueError."""
    pad = make_padding(64)
    enc = encode(pad, 1, 0, 1, 100, 100)
    corrupted = enc[:4] + bytes([255]) + enc[5:]
    with pytest.raises(ValueError, match="[Vv]ersion"):
        decode(corrupted)


def test_bva_pacer_rate_1_msg_s() -> None:
    """BVA: Low boundary rate 1 msg/s creates 1-second interval slots."""
    t0 = 1_000_000_000_000
    pacer = Pacer(profile=RateProfile(base_rate=1.0), t_zero_ns=t0)
    slots = pacer.due(t0 + 2_000_000_000)
    assert len(slots) == 2
    assert slots[1] - slots[0] == 1_000_000_000


def test_bva_pacer_rate_100k_msg_s() -> None:
    """BVA: High boundary rate 100,000 msg/s creates 10 microsecond interval slots."""
    t0 = 1_000_000_000_000
    pacer = Pacer(profile=RateProfile(base_rate=100_000.0), t_zero_ns=t0)
    # 1 ms = 1,000,000 ns -> 100 slots spaced by 10,000 ns
    slots = pacer.due(t0 + 1_000_000)
    assert len(slots) == 100
    assert slots[1] - slots[0] == 10_000


def test_bva_pacer_sub_hertz_rate() -> None:
    """BVA: Sub-hertz rate 0.5 msg/s creates 2-second interval slots."""
    t0 = 1_000_000_000_000
    pacer = Pacer(profile=RateProfile(base_rate=0.5), t_zero_ns=t0)
    slots = pacer.due(t0 + 4_000_000_000)
    assert len(slots) == 2
    assert slots[1] - slots[0] == 2_000_000_000


def test_bva_pacer_burst_factor_one() -> None:
    """BVA: burst_factor = 1.0 results in unchanged rate."""
    prof = RateProfile(base_rate=500.0, burst_factor=1.0, burst_duration_s=10.0)
    assert prof.rate_at(5.0) == 500.0


def test_bva_pacer_burst_factor_ten() -> None:
    """BVA: burst_factor = 10.0 increases rate by exactly 10x."""
    prof = RateProfile(base_rate=100.0, burst_factor=10.0, burst_duration_s=5.0)
    assert prof.rate_at(2.0) == 1000.0


def test_bva_pacer_burst_duration_zero() -> None:
    """BVA: burst_duration_s = 0.0 never triggers burst rate."""
    prof = RateProfile(base_rate=100.0, burst_factor=5.0, burst_duration_s=0.0)
    assert prof.rate_at(0.0) == 100.0


def test_bva_pacer_skip_to_exact_one_slot() -> None:
    """BVA: skip_to over exactly 1 slot drops exactly 1 slot."""
    t0 = 1_000_000_000_000
    pacer = Pacer(profile=RateProfile(base_rate=1000.0), t_zero_ns=t0)
    dropped = pacer.skip_to(t0 + 1_000_000)
    assert dropped == 1


def test_bva_pacer_skip_to_zero_slots() -> None:
    """BVA: skip_to without advancing time drops 0 slots."""
    t0 = 1_000_000_000_000
    pacer = Pacer(profile=RateProfile(base_rate=1000.0), t_zero_ns=t0)
    dropped = pacer.skip_to(t0)
    assert dropped == 0


def test_bva_pacer_skip_to_large_outage() -> None:
    """BVA: skip_to over 100s outage at 1000 msg/s drops 100,000 slots."""
    t0 = 1_000_000_000_000
    pacer = Pacer(profile=RateProfile(base_rate=1000.0), t_zero_ns=t0)
    dropped = pacer.skip_to(t0 + 100_000_000_000)
    assert dropped == 100_000


def test_bva_pacer_due_same_timestamp_idempotent() -> None:
    """BVA: Calling due with the same now_ns twice emits 0 additional slots on second call."""
    t0 = 1_000_000_000_000
    pacer = Pacer(profile=RateProfile(base_rate=1000.0), t_zero_ns=t0)
    s1 = pacer.due(t0 + 5_000_000)
    assert len(s1) == 5
    s2 = pacer.due(t0 + 5_000_000)
    assert len(s2) == 0
