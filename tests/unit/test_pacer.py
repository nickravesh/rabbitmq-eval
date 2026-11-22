"""Alias and additional unit tests for pacing and rate profile per §7.1 and §8 Phase 1."""

from rmqbench.workload.pacing import Pacer, RateProfile
from tests.unit.test_pacing import *


def test_pacer_next_wakeup_ns() -> None:
    """Verify next_wakeup_ns computes monotonic wakeup timestamp for next due slot."""
    t0 = 1_000_000_000_000
    profile = RateProfile(base_rate=1000.0)
    pacer = Pacer(profile=profile, t_zero_ns=t0)
    # At 1000 msg/s, slot interval is 1 ms (1_000_000 ns)
    assert pacer.next_wakeup_ns() == t0 + 1_000_000

    # Advance one slot
    due = pacer.due(t0 + 1_000_000)
    assert len(due) == 1
    assert pacer.next_wakeup_ns() == t0 + 2_000_000


def test_rate_profile_ramp() -> None:
    """Verify linear ramp interpolation in RateProfile."""
    profile = RateProfile(
        base_rate=500.0,
        warmup_s=10.0,
        ramp_from_rate=100.0,
        ramp_to_rate=500.0,
        ramp_duration_s=20.0,
    )
    # Before warmup finishes
    assert profile.rate_at(5.0) == 100.0
    # At warmup end (ramp start)
    assert profile.rate_at(10.0) == 100.0
    # Midway through ramp
    assert profile.rate_at(20.0) == 300.0
    # At ramp end
    assert profile.rate_at(30.0) == 500.0
    # After ramp end
    assert profile.rate_at(40.0) == 500.0


def test_rate_profile_from_workload_n_producers() -> None:
    """Verify from_workload with n_producers positional and keyword."""
    w = {"rate_total": 2000, "producers": 2}
    p1 = RateProfile.from_workload(w, 4)
    assert p1.base_rate == 500.0

    p2 = RateProfile.from_workload(w, warmup_s=5.0)
    assert p2.base_rate == 1000.0
    assert p2.warmup_s == 5.0
