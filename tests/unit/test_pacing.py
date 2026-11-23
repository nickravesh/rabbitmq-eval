"""Unit tests for pacing and rate profile (P1-P3) per §7.1."""

import pytest
from rmqbench.workload.pacing import Pacer, RateProfile


def test_p1_steady_rate_due_spacing():
    """P1: profile 1000 msg/s per producer. due(t0 + 10 ms) yields 10 intended times spaced exactly 1 000 000 ns."""
    t0 = 1_000_000_000_000  # arbitrary baseline monotonic ns
    # A steady profile of 1000 msg/s
    profile = RateProfile(base_rate=1000.0)
    pacer = Pacer(profile=profile, t_zero_ns=t0)

    # After 10 ms (10,000,000 ns), at 1000 msg/s (interval 1,000,000 ns), exactly 10 slots are due
    now_ns = t0 + 10_000_000
    times = pacer.due(now_ns)
    assert len(times) == 10

    # Verify spacing between consecutive intended times is exactly 1,000,000 ns
    for i in range(1, len(times)):
        assert times[i] - times[i - 1] == 1_000_000, f"Expected 1ms spacing at index {i}"


def test_p2_burst_profile_rate_at():
    """P2: burst profile (base 100, x5, at_s=30, duration_s=10, warmup_s=15).

    rate_at = 100 before relative 45 s, 500 during [45, 55), 100 after.
    """
    profile = RateProfile(
        base_rate=100.0,
        burst_factor=5.0,
        burst_at_s=30.0,
        burst_duration_s=10.0,
        warmup_s=15.0,
    )

    # Before burst: relative time < 45 s
    assert profile.rate_at(0.0) == 100.0
    assert profile.rate_at(15.0) == 100.0
    assert profile.rate_at(44.9) == 100.0

    # During burst: [45.0, 55.0)
    assert profile.rate_at(45.0) == 500.0
    assert profile.rate_at(50.0) == 500.0
    assert profile.rate_at(54.999) == 500.0

    # After burst: >= 55.0 s
    assert profile.rate_at(55.0) == 100.0
    assert profile.rate_at(60.0) == 100.0


def test_p3_skip_to_outage_handling():
    """P3: skip_to(now) after a 2-s outage at 1000 msg/s returns 2000 and does not emit a catch-up burst."""
    t0 = 1_000_000_000_000
    profile = RateProfile(base_rate=1000.0)
    pacer = Pacer(profile=profile, t_zero_ns=t0)

    # Advance 1 second normal operation
    now_1s = t0 + 1_000_000_000
    emitted_1s = pacer.due(now_1s)
    assert len(emitted_1s) == 1000

    # Simulate an outage lasting 2.0 seconds: from now_1s to now_3s
    now_3s = now_1s + 2_000_000_000

    # skip_to(now_3s) must drop the 2000 elapsed slots
    dropped = pacer.skip_to(now_3s)
    assert dropped == 2000, f"Expected 2000 dropped slots, got {dropped}"

    # Immediately calling due(now_3s) should not emit a burst of 2000 dropped items
    post_skip_due = pacer.due(now_3s)
    assert len(post_skip_due) <= 1, f"Expected no catch-up burst, got {len(post_skip_due)}"

    # Advancing another 10 ms should emit normal 10 slots
    now_3s_10ms = now_3s + 10_000_000
    normal_slots = pacer.due(now_3s_10ms)
    assert len(normal_slots) == 10


def test_burst_profile_from_nested_spec_block():
    """§4.1 nested `burst:` block (W3: base 2000 total, x5 at 30 s into the window for 10 s, 3 producers)."""
    from rmqbench.spec import BurstSpec, WorkloadSpec
    from rmqbench.workload.pacing import RateProfile

    wl = WorkloadSpec(producers=3, rate_total=2000, pattern="burst", burst=BurstSpec(factor=5, at_s=30, duration_s=10))
    p = RateProfile.from_workload(wl, n_producers=3, warmup_s=15)
    assert abs(p.rate_at(44.9) - 2000 / 3) < 1e-9
    assert abs(p.rate_at(45.0) - 10000 / 3) < 1e-9
    assert abs(p.rate_at(54.99) - 10000 / 3) < 1e-9
    assert abs(p.rate_at(55.0) - 2000 / 3) < 1e-9


def test_burst_block_ignored_for_steady_pattern():
    from rmqbench.spec import BurstSpec, WorkloadSpec
    from rmqbench.workload.pacing import RateProfile

    wl = WorkloadSpec(producers=1, rate_total=100, pattern="steady", burst=BurstSpec(factor=5, at_s=0, duration_s=10))
    assert RateProfile.from_workload(wl, n_producers=1, warmup_s=0).rate_at(5) == 100
