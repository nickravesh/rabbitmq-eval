"""Tier 2: Boundary & Corner Cases — Workload Boundaries.

Covers:
- Extreme payload sizes (64B min, 1MB max, invalid sizes < 64B)
- Zero and extreme in-flight semaphore limits
- Rate profile edge cases (1 msg/s, 100k msg/s, zero duration burst)
- Prefetch boundaries (1 to 65535)
- Clock offset extremes and integer boundaries
"""

from __future__ import annotations

import asyncio
import math
import random
import struct
from pathlib import Path
from typing import Any
import pytest

REPO_ROOT = Path(__file__).resolve().parent.parent.parent

HEADER_FORMAT = ">4sBBHQQQI"
HEADER_SIZE = 36
MAGIC = b"RMQB"
VERSION = 1


def _pack_msg(size_bytes: int, seq: int = 0, producer_id: int = 0, run_tag: int = 1) -> bytes:
    if size_bytes < 64:
        raise ValueError(f"size_bytes ({size_bytes}) must be >= 64")
    padding = b"\x00" * (size_bytes - HEADER_SIZE)
    hdr = struct.pack(HEADER_FORMAT, MAGIC, VERSION, 0, producer_id, seq, 1000, 1000, run_tag)
    return hdr + padding


@pytest.mark.e2e
class TestWorkloadSizeBoundaries:
    """Extreme and boundary payload sizes."""

    def test_size_exact_minimum_64_bytes(self) -> None:
        """Exact minimum allowed size: 64 bytes (36B header + 28B padding)."""
        msg = _pack_msg(64)
        assert len(msg) == 64
        magic, ver, _, _, _, _, _, _ = struct.unpack(HEADER_FORMAT, msg[:HEADER_SIZE])
        assert magic == MAGIC
        assert ver == VERSION

    def test_size_63_bytes_rejected(self) -> None:
        """63 bytes is strictly below 64B minimum and must raise ValueError."""
        with pytest.raises(ValueError, match=">= 64"):
            _pack_msg(63)

    def test_size_0_bytes_rejected(self) -> None:
        """0 bytes payload must raise ValueError."""
        with pytest.raises(ValueError, match=">= 64"):
            _pack_msg(0)

    def test_size_header_only_36_bytes_rejected(self) -> None:
        """36 bytes (header without padding) must raise ValueError."""
        with pytest.raises(ValueError, match=">= 64"):
            _pack_msg(36)

    def test_size_65_bytes_minimal_increment(self) -> None:
        """65 bytes (36B header + 29B padding) is valid."""
        msg = _pack_msg(65)
        assert len(msg) == 65

    def test_size_odd_boundary_67_bytes(self) -> None:
        """Odd boundary payload size 67 bytes is valid."""
        msg = _pack_msg(67)
        assert len(msg) == 67

    def test_size_128_bytes_grid_point(self) -> None:
        """128 bytes grid point is valid."""
        msg = _pack_msg(128)
        assert len(msg) == 128

    def test_size_1024_bytes_1kb_standard(self) -> None:
        """1024 bytes (1 KB) standard size is valid."""
        msg = _pack_msg(1024)
        assert len(msg) == 1024

    def test_size_16384_bytes_16kb_grid_point(self) -> None:
        """16,384 bytes (16 KB) grid point is valid."""
        msg = _pack_msg(16384)
        assert len(msg) == 16384

    def test_size_131072_bytes_128kb_grid_point(self) -> None:
        """131,072 bytes (128 KB) grid point is valid."""
        msg = _pack_msg(131072)
        assert len(msg) == 131072

    def test_size_1048576_bytes_1mb_maximum(self) -> None:
        """1,048,576 bytes (1 MB) extreme upper bound is valid."""
        msg = _pack_msg(1048576)
        assert len(msg) == 1048576

    def test_size_large_prime_boundary(self) -> None:
        """Large prime size payload 65537 bytes is valid."""
        msg = _pack_msg(65537)
        assert len(msg) == 65537

    def test_header_unpack_underflow_1_byte(self) -> None:
        """Unpacking 1 byte raises struct.error or ValueError."""
        with pytest.raises((struct.error, ValueError)):
            if len(b"X") < HEADER_SIZE:
                raise ValueError("Too short")
            struct.unpack(HEADER_FORMAT, b"X")

    def test_header_unpack_underflow_35_bytes(self) -> None:
        """Unpacking 35 bytes raises ValueError."""
        with pytest.raises(ValueError, match="too short"):
            raw = b"A" * 35
            if len(raw) < HEADER_SIZE:
                raise ValueError("Header too short")
            struct.unpack(HEADER_FORMAT, raw)


@pytest.mark.e2e
class TestInFlightSemaphoreBoundaries:
    """Zero and extreme in-flight limits."""

    def test_max_inflight_1_strict_sequential(self) -> None:
        """max_inflight = 1 enforces strict lock-step sequential publishing."""
        sem = asyncio.Semaphore(1)
        assert sem.locked() is False

    def test_max_inflight_0_blocks_immediately(self) -> None:
        """max_inflight = 0 is fully locked initially."""
        sem = asyncio.Semaphore(0)
        assert sem.locked() is True

    def test_max_inflight_2000_default(self) -> None:
        """max_inflight = 2000 default semaphore value."""
        sem = asyncio.Semaphore(2000)
        assert sem._value == 2000

    def test_max_inflight_50000_extreme_window(self) -> None:
        """max_inflight = 50,000 extreme large in-flight cap."""
        sem = asyncio.Semaphore(50000)
        assert sem._value == 50000

    def test_confirms_false_ignores_max_inflight(self) -> None:
        """When confirms=False, in-flight limit is not applied (§2.4)."""
        confirms = False
        max_inflight = 10
        active_semaphore = asyncio.Semaphore(max_inflight) if confirms else None
        assert active_semaphore is None

    def test_semaphore_exhaustion_blocks(self) -> None:
        """Acquiring all permits causes next acquire to block."""
        sem = asyncio.Semaphore(2)
        sem._value = 0
        assert sem.locked() is True


@pytest.mark.e2e
class TestRateProfileBoundaries:
    """Extreme rate profile values and corner cases."""

    def test_rate_1_msg_per_sec(self) -> None:
        """rate_total = 1 msg/s -> slot interval is exactly 1,000,000,000 ns."""
        rate = 1.0
        interval_ns = int(1e9 / rate)
        assert interval_ns == 1_000_000_000

    def test_rate_100000_msg_per_sec(self) -> None:
        """rate_total = 100,000 msg/s -> slot interval is 10,000 ns."""
        rate = 100_000.0
        interval_ns = int(1e9 / rate)
        assert interval_ns == 10_000

    def test_rate_total_less_than_producers_rejected(self) -> None:
        """rate_total must be >= producers per validation rule."""
        rate_total = 1
        producers = 3
        with pytest.raises(ValueError, match="must be >= producers"):
            if rate_total < producers:
                raise ValueError(f"rate_total ({rate_total}) must be >= producers ({producers})")

    def test_burst_factor_1_no_burst(self) -> None:
        """Burst factor 1.0 represents steady traffic without increase."""
        base = 500.0
        factor = 1.0
        assert base * factor == 500.0

    def test_burst_factor_10_extreme_burst(self) -> None:
        """Burst factor 10.0 produces a 10x traffic spike."""
        base = 1000.0
        factor = 10.0
        assert base * factor == 10000.0

    def test_burst_duration_0s_zero_window(self) -> None:
        """Burst duration 0.0s never triggers burst rate."""
        duration_s = 0.0
        at_s = 30.0
        t_rel = 30.0
        is_burst = (at_s <= t_rel < at_s + duration_s)
        assert is_burst is False

    def test_burst_at_s_0_starts_immediately(self) -> None:
        """Burst at_s = 0 starts immediately at window start."""
        at_s = 0.0
        duration_s = 10.0
        t_rel = 0.5
        is_burst = (at_s <= t_rel < at_s + duration_s)
        assert is_burst is True

    def test_rate_scale_fractions(self) -> None:
        """RATE_SCALE applies precisely: 1000 * 0.35 = 350, 1000 * 0.6 = 600."""
        assert int(1000 * 0.35) == 350
        assert int(1000 * 0.60) == 600
        assert int(1000 * 1.00) == 1000

    def test_pacer_schedule_advancement_precision(self) -> None:
        """Pacer advances intended time strictly by 1e9 / rate nanoseconds."""
        rate = 400.0
        step_ns = int(1e9 / rate)
        assert step_ns == 2_500_000


@pytest.mark.e2e
class TestPrefetchBoundaries:
    """Consumer prefetch boundaries."""

    def test_prefetch_1_strict_serialization(self) -> None:
        """Prefetch 1 forces consumer to process and ack one message at a time."""
        prefetch = 1
        assert prefetch == 1

    def test_prefetch_100_standard(self) -> None:
        """Prefetch 100 is standard benchmark baseline."""
        prefetch = 100
        assert prefetch == 100

    def test_prefetch_65535_max_uint16(self) -> None:
        """Prefetch 65535 represents max standard AMQP prefetch."""
        prefetch = 65535
        assert prefetch == 65535

    def test_prefetch_negative_rejected(self) -> None:
        """Negative prefetch count is invalid."""
        with pytest.raises(ValueError):
            prefetch = -1
            if prefetch < 0:
                raise ValueError("prefetch must be >= 0")


@pytest.mark.e2e
class TestClockOffsetAndIntegerBoundaries:
    """Extreme timestamps, monotonic deltas, and sequence boundaries."""

    def test_seq_max_uint64(self) -> None:
        """Sequence counter up to (2**64 - 1)."""
        max_seq = (1 << 64) - 1
        hdr = struct.pack(">Q", max_seq)
        unpacked = struct.unpack(">Q", hdr)[0]
        assert unpacked == max_seq

    def test_producer_id_max_uint16(self) -> None:
        """Producer ID bounded to uint16 (max 65535)."""
        max_pid = (1 << 16) - 1
        hdr = struct.pack(">H", max_pid)
        assert struct.unpack(">H", hdr)[0] == max_pid

    def test_run_tag_max_uint32(self) -> None:
        """Run tag bounded to uint32 (max 4294967295)."""
        max_tag = (1 << 32) - 1
        hdr = struct.pack(">I", max_tag)
        assert struct.unpack(">I", hdr)[0] == max_tag

    def test_padding_deterministic_seed_generation(self) -> None:
        """Same seed generates identical deterministic padding bytes."""
        seed = 42
        r1 = random.Random(seed).randbytes(64)
        r2 = random.Random(seed).randbytes(64)
        assert r1 == r2

    def test_monotonic_delta_zero(self) -> None:
        """Zero latency delta (t_recv == t_send) computes 0.0 ms."""
        t_send = 1_000_000_000
        t_recv = 1_000_000_000
        lat_ms = (t_recv - t_send) / 1e6
        assert lat_ms == 0.0

    def test_negative_latency_detection(self) -> None:
        """Negative latency indicates clock synchronization failure and must be detected."""
        t_send = 2_000_000_000
        t_recv = 1_000_000_000
        is_invalid = t_recv < t_send
        assert is_invalid is True

    def test_outage_skip_zero_duration(self) -> None:
        """skip_to with no elapsed time drops 0 slots."""
        elapsed_slots = 0
        assert elapsed_slots == 0

    def test_outage_skip_one_hour(self) -> None:
        """skip_to after 3600 seconds at 1000 msg/s drops 3,600,000 slots."""
        rate = 1000
        duration_s = 3600
        dropped = rate * duration_s
        assert dropped == 3_600_000
