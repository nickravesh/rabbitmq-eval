"""§7.1 C1-C6 (recovery metrics, §5.5)."""

from __future__ import annotations

import pytest

from rmqbench.metrics.recovery import compute_recovery
from tests.fixtures.synthetic_run_scenarios import fault_run_c1, fault_run_continuous, steady_run


def test_C1_full_recovery_record():
    r = compute_recovery(fault_run_c1().build())
    assert r["G_s"] == 0.5
    assert r["outage_start_s"] == pytest.approx(0.0)
    assert r["outage_s"] == pytest.approx(6.5)
    assert r["t_publish_resumed_s"] == pytest.approx(6.5)
    assert r["consume_stall_s"] == pytest.approx(7.0)
    assert r["t_consume_resumed_s"] == pytest.approx(7.0)
    assert r["B_msg_s"] == 100
    assert r["t_recovered_s"] == pytest.approx(7.0)
    assert r["t_drained_s"] == pytest.approx(12.0)
    assert r["client_reconnect_s"] == pytest.approx(6.3)
    assert not r["fault_invisible"] and not r["never_resumed"] and not r["never_recovered"]


def test_C2_fault_invisible():
    r = compute_recovery(fault_run_continuous().build())
    assert r["fault_invisible"] is True
    assert r["outage_s"] == 0
    assert r["no_dip"] is True and r["t_recovered_s"] == 0
    assert r["no_backlog"] is True and r["t_drained_s"] == 0
    assert r["consume_stall_s"] == 0
    assert r["client_reconnect_s"] is None


def test_C3_never_resumed():
    r = compute_recovery(fault_run_continuous(confirms_stop_at=45.0).build())
    assert r["never_resumed"] is True
    assert r["outage_s"] is None
    assert r["outage_censored_s"] == pytest.approx(105.0 - 45.0)


def test_C4_short_gap_below_floor_threshold():
    # 1000 confirms/s before the fault: median gap 1 ms -> G = max(0.5 s, 20 ms) = 0.5 s
    r = compute_recovery(fault_run_continuous(confirm_rate=1000, gap_after_fault=(45.0, 45.3)).build())
    assert r["G_s"] == pytest.approx(0.5)
    assert r["fault_invisible"] is True


def test_C2b_partial_bin_at_stop_is_not_a_dip():
    # t_stop 0.35 ms after a bin edge: bin [105, 106) is (almost) empty because production ended,
    # not because of the fault. Dip bins must lie fully inside [t_f, t_stop) like recovery bins (DEV-013).
    r = compute_recovery(fault_run_continuous(stop_offset_s=0.00035).build())
    assert r["no_dip"] is True and r["t_recovered_s"] == 0
    assert not r["never_recovered"]


def test_C2c_confirms_off_r1_not_applicable():
    # No confirms -> no confirm times: R1 is undefined, never "never resumed" (DEV-014)
    r = compute_recovery(fault_run_continuous(confirms_off=True, gap_after_fault=(45.0, 60.0)).build())
    assert r["r1_applicable"] is False
    assert r["never_resumed"] is None and r["fault_invisible"] is None and r["outage_s"] is None
    assert r["consume_stall_s"] == pytest.approx(15.0, abs=0.05)


def test_C5_gap_below_scaled_threshold():
    # 20 confirms/s: median gap 50 ms -> G = 1.0 s; a 0.8-s gap is ignored
    r = compute_recovery(fault_run_continuous(confirm_rate=20, gap_after_fault=(45.0, 45.8)).build())
    assert r["G_s"] == pytest.approx(1.0)
    assert r["fault_invisible"] is True


def test_C6_never_recovered():
    r = compute_recovery(fault_run_continuous(consumed_after_fault=50).build())
    assert r["no_dip"] is False
    assert r["never_recovered"] is True
    assert r["t_recovered_s"] is None


def test_steady_run_has_no_recovery_record():
    assert compute_recovery(steady_run(offered=100, warmup_s=1, duration_s=5).build()) is None
