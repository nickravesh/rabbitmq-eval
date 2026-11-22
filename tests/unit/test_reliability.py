"""§7.1 R1-R7 (reliability accounting, §5.3)."""

from __future__ import annotations

from rmqbench.metrics.flags import is_valid, run_flags
from rmqbench.metrics.reliability import account
from tests.fixtures.synthetic_run_builder import (
    OUTCOME_ACKED,
    OUTCOME_NACKED,
    OUTCOME_UNCONFIRMED,
    OUTCOME_UNKNOWN,
    SyntheticRunBuilder,
)
from tests.fixtures.synthetic_run_scenarios import ns


def r1_builder(drain_status: str = "complete") -> SyntheticRunBuilder:
    b = SyntheticRunBuilder("r1")
    b.set_workload(rate_total=10, warmup_s=0, duration_s=10, drain_status=drain_status)
    for s in range(100):
        b.add_pub_row(seq=s, t_intended_ns=ns(s / 10), t_send_ns=ns(s / 10), t_confirm_ns=ns(s / 10 + 0.01),
                      outcome=OUTCOME_ACKED)
    for s in range(90):
        b.add_deliv_row(seq=s, t_send_ns=ns(s / 10), t_recv_ns=ns(s / 10 + 0.02))
    for s in range(90, 95):
        b.add_deliv_row(seq=s, t_send_ns=ns(s / 10), t_recv_ns=ns(s / 10 + 0.02))
        b.add_deliv_row(seq=s, t_send_ns=ns(s / 10), t_recv_ns=ns(s / 10 + 1.0), redelivered=True)
    return b


def test_R1_lost_and_duplicates():
    a = account(r1_builder().build())
    assert a["lost"] == 5
    assert a["duplicates"] == 5
    assert a["dup_messages"] == 5
    assert a["delivered_distinct"] == 95
    assert a["delivery_ratio"] == 0.95
    assert a["redelivered_rows"] == 5
    assert a["unexpected"] == 0


def test_R2_unknown_never_lost():
    b = r1_builder()
    for s in range(100, 110):
        b.add_pub_row(seq=s, t_send_ns=ns(10 + s / 100), t_confirm_ns=0, outcome=OUTCOME_UNKNOWN)
    for s in range(100, 103):
        b.add_deliv_row(seq=s, t_send_ns=ns(10 + s / 100), t_recv_ns=ns(11))
    a = account(b.build())
    assert a["unknown_delivered"] == 3
    assert a["unknown_undelivered"] == 7
    assert a["lost"] == 5


def test_R3_nacks():
    b = r1_builder()
    for s in range(200, 206):
        b.add_pub_row(seq=s, t_send_ns=ns(5), t_confirm_ns=ns(5.1), outcome=OUTCOME_NACKED)
    b.add_deliv_row(seq=205, t_send_ns=ns(5), t_recv_ns=ns(5.2))
    a = account(b.build())
    assert a["nacked_undelivered"] == 5
    assert a["nack_but_delivered"] == 1


def test_R4_confirms_off():
    b = SyntheticRunBuilder("r4")
    b.set_workload(rate_total=10, warmup_s=0, duration_s=10, confirms=False)
    for s in range(100):
        b.add_pub_row(seq=s, t_send_ns=ns(s / 10), t_confirm_ns=0, outcome=OUTCOME_UNCONFIRMED)
        if s < 97:
            b.add_deliv_row(seq=s, t_send_ns=ns(s / 10), t_recv_ns=ns(s / 10 + 0.01))
    a = account(b.build())
    assert a["lost"] is None
    assert a["lost_unconfirmed_mode"] == 3
    assert a["delivery_ratio"] == 0.97


def _ooo_builder(consumers: int) -> SyntheticRunBuilder:
    b = SyntheticRunBuilder("r5")
    b.set_workload(rate_total=10, warmup_s=0, duration_s=1, consumers=consumers)
    for s in range(5):
        b.add_pub_row(seq=s, t_send_ns=ns(s / 10), t_confirm_ns=ns(s / 10 + 0.01))
    for i, s in enumerate([0, 1, 3, 2, 4]):
        b.add_deliv_row(seq=s, t_send_ns=ns(s / 10), t_recv_ns=ns(1 + i / 10))
    return b


def test_R5_out_of_order_single_consumer():
    assert account(_ooo_builder(1).build())["out_of_order"] == 1


def test_R5_out_of_order_null_with_two_consumers():
    assert account(_ooo_builder(2).build())["out_of_order"] is None


def test_R5_out_of_order_null_after_consumer_crash():
    b = _ooo_builder(1)
    b.add_event(ns(0.5), "crash_injected")
    assert account(b.build())["out_of_order"] is None


def test_R6_drain_timeout():
    run = r1_builder(drain_status="timeout").build()
    a = account(run)
    assert a["lost"] is None
    assert a["delivery_ratio"] is None
    flags = run_flags(run, a)
    assert "drain_incomplete" in flags
    assert is_valid(flags)  # drain_incomplete excludes the run from reliability only


def test_R7_unexpected_key():
    b = r1_builder()
    b.add_deliv_row(seq=9999, t_send_ns=ns(1), t_recv_ns=ns(2))
    run = b.build()
    a = account(run)
    assert a["unexpected"] == 1
    flags = run_flags(run, a)
    assert "unexpected_messages" in flags
    assert not is_valid(flags)


def test_unexpected_includes_consumer_rejected_messages():
    b = r1_builder()
    b.set_unexpected(0, 2)
    assert account(b.build())["unexpected"] == 2
