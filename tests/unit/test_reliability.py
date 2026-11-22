"""Unit tests for reliability accounting and message bucketing (R1-R7) per §7.1."""

import pandas as pd
import pytest
from rmqbench.metrics.flags import is_valid, run_flags
from rmqbench.metrics.reliability import account
from tests.fixtures.synthetic_run_builder import (
    OUTCOME_ACKED,
    OUTCOME_NACKED,
    OUTCOME_UNCONFIRMED,
    OUTCOME_UNKNOWN,
    SyntheticRunBuilder,
)


def test_r1_loss_and_duplicates_accounting(run_builder: SyntheticRunBuilder):
    """R1: 1 producer, seq 0-99 ACKED. Delivered: 0-89 once, 90-94 twice, 95-99 never. Drain complete.

    lost = 5, duplicates = 5, dup_messages = 5, delivered_distinct = 95, delivery_ratio = 0.95.
    """
    run_builder.set_workload(producers=1, consumers=1, confirms=True, drain_status="complete")
    t0 = run_builder.meta["t_marks"]["t0_ns"]

    # Publishes: 0-99 all ACKED
    for seq in range(100):
        t_send = t0 + seq * 1_000_000
        run_builder.add_pub_row(seq=seq, t_send_ns=t_send, t_confirm_ns=t_send + 500_000, outcome=OUTCOME_ACKED)

    # Deliveries: 0-89 delivered once
    for seq in range(90):
        t_recv = t0 + seq * 1_000_000 + 200_000
        run_builder.add_deliv_row(seq=seq, t_recv_ns=t_recv, redelivered=False)

    # 90-94 delivered twice
    for seq in range(90, 95):
        t_recv1 = t0 + seq * 1_000_000 + 200_000
        t_recv2 = t0 + seq * 1_000_000 + 400_000
        run_builder.add_deliv_row(seq=seq, t_recv_ns=t_recv1, redelivered=False)
        run_builder.add_deliv_row(seq=seq, t_recv_ns=t_recv2, redelivered=True)

    # 95-99 never delivered

    run_data = run_builder.build()
    res = account(run_data)

    assert res["sent"] == 100
    assert res["acked"] == 100
    assert res["delivered_distinct"] == 95
    assert res["lost"] == 5
    assert res["duplicates"] == 5
    assert res["dup_messages"] == 5
    assert res["delivery_ratio"] == pytest.approx(0.95)


def test_r2_unknown_outcomes_not_counted_as_lost(run_builder: SyntheticRunBuilder):
    """R2: add seq 100-109 with outcome UNKNOWN, of which 3 delivered.

    unknown_delivered = 3, unknown_undelivered = 7, lost is still 5.
    """
    test_r1_loss_and_duplicates_accounting(run_builder)
    t0 = run_builder.meta["t_marks"]["t0_ns"]

    # Add seq 100-109 as UNKNOWN
    for seq in range(100, 110):
        t_send = t0 + seq * 1_000_000
        run_builder.add_pub_row(seq=seq, t_send_ns=t_send, t_confirm_ns=0, outcome=OUTCOME_UNKNOWN)

    # 3 of them delivered (100, 101, 102)
    for seq in range(100, 103):
        t_recv = t0 + seq * 1_000_000 + 200_000
        run_builder.add_deliv_row(seq=seq, t_recv_ns=t_recv, redelivered=False)

    run_data = run_builder.build()
    res = account(run_data)

    assert res["unknown"] == 10
    assert res["unknown_delivered"] == 3
    assert res["unknown_undelivered"] == 7
    # Crucial property: UNKNOWN messages are NEVER counted as lost
    assert res["lost"] == 5


def test_r3_nacked_outcomes_handling(run_builder: SyntheticRunBuilder):
    """R3: 5 NACKED undelivered + 1 NACKED delivered -> nacked_undelivered = 5, nack_but_delivered = 1."""
    run_builder.set_workload(producers=1, consumers=1, confirms=True, drain_status="complete")
    t0 = run_builder.meta["t_marks"]["t0_ns"]

    # 6 NACKED messages (seq 0-5)
    for seq in range(6):
        t_send = t0 + seq * 1_000_000
        run_builder.add_pub_row(seq=seq, t_send_ns=t_send, t_confirm_ns=t_send + 100_000, outcome=OUTCOME_NACKED)

    # seq 0 delivered (anomaly), seq 1-5 undelivered
    run_builder.add_deliv_row(seq=0, t_recv_ns=t0 + 200_000)

    run_data = run_builder.build()
    res = account(run_data)

    assert res["nacked"] == 6
    assert res["nack_but_delivered"] == 1
    assert res["nacked_undelivered"] == 5


def test_r4_confirms_disabled_unconfirmed_mode(run_builder: SyntheticRunBuilder):
    """R4: confirms off: 100 UNCONFIRMED, 97 delivered -> lost = null, lost_unconfirmed_mode = 3, delivery_ratio = 0.97."""
    run_builder.set_workload(producers=1, consumers=1, confirms=False, drain_status="complete")
    t0 = run_builder.meta["t_marks"]["t0_ns"]

    for seq in range(100):
        t_send = t0 + seq * 1_000_000
        run_builder.add_pub_row(seq=seq, t_send_ns=t_send, t_confirm_ns=0, outcome=OUTCOME_UNCONFIRMED)
        if seq < 97:
            run_builder.add_deliv_row(seq=seq, t_recv_ns=t_send + 100_000)

    run_data = run_builder.build()
    res = account(run_data)

    assert res["unconfirmed"] == 100
    assert res["delivered_distinct"] == 97
    assert res["lost"] is None or pd.isna(res["lost"])
    assert res["lost_unconfirmed_mode"] == 3
    assert res["delivery_ratio"] == pytest.approx(0.97)


def test_r5_out_of_order_single_vs_multi_consumer(run_builder: SyntheticRunBuilder):
    """R5: single consumer, delivery order seq 0,1,3,2,4 -> out_of_order = 1; with two consumers -> null."""
    # Scenario A: single consumer on the queue
    run_builder.set_workload(producers=1, consumers=1, confirms=True, drain_status="complete")
    t0 = run_builder.meta["t_marks"]["t0_ns"]

    for seq in range(5):
        run_builder.add_pub_row(seq=seq, t_send_ns=t0 + seq * 1_000_000, outcome=OUTCOME_ACKED)

    # Deliveries in order: 0, 1, 3, 2, 4
    # Seq 2 arrives after seq 3, so seq 2 is out of order (1 out_of_order message)
    delivery_seqs = [0, 1, 3, 2, 4]
    for idx, seq in enumerate(delivery_seqs):
        run_builder.add_deliv_row(
            seq=seq,
            consumer_id=0,
            t_recv_ns=t0 + (idx + 1) * 1_000_000,
            redelivered=False,
        )

    run_data_single = run_builder.build()
    res_single = account(run_data_single)
    assert res_single["out_of_order"] == 1

    # Scenario B: two consumers on the queue (competing consumers -> out_of_order is null per §5.3)
    builder_multi = SyntheticRunBuilder()
    builder_multi.set_workload(producers=1, consumers=2, confirms=True, drain_status="complete")
    for seq in range(5):
        builder_multi.add_pub_row(seq=seq, t_send_ns=t0 + seq * 1_000_000, outcome=OUTCOME_ACKED)
    for idx, seq in enumerate(delivery_seqs):
        builder_multi.add_deliv_row(
            seq=seq,
            consumer_id=idx % 2,
            t_recv_ns=t0 + (idx + 1) * 1_000_000,
            redelivered=False,
        )

    run_data_multi = builder_multi.build()
    res_multi = account(run_data_multi)
    assert res_multi["out_of_order"] is None or pd.isna(res_multi["out_of_order"])


def test_r6_drain_timeout_nullifies_lost_and_ratio(run_builder: SyntheticRunBuilder):
    """R6: R1 setup but drain_status = timeout -> lost = null, delivery_ratio = null, flag drain_incomplete."""
    # Reuse R1 logic with drain_status = "timeout"
    run_builder.set_workload(producers=1, consumers=1, confirms=True, drain_status="timeout")
    t0 = run_builder.meta["t_marks"]["t0_ns"]

    for seq in range(100):
        t_send = t0 + seq * 1_000_000
        run_builder.add_pub_row(seq=seq, t_send_ns=t_send, t_confirm_ns=t_send + 500_000, outcome=OUTCOME_ACKED)
    for seq in range(95):
        run_builder.add_deliv_row(seq=seq, t_recv_ns=t0 + seq * 1_000_000 + 200_000)

    run_data = run_builder.build()
    res = account(run_data)

    # Incomplete drain must NOT falsely label messages as lost
    assert res["lost"] is None or pd.isna(res["lost"])
    assert res["delivery_ratio"] is None or pd.isna(res["delivery_ratio"])

    flags = run_flags(run_data)
    assert "drain_incomplete" in flags


def test_r7_unexpected_message_invalidates_run(run_builder: SyntheticRunBuilder):
    """R7: delivery row with key not in the publish log -> unexpected = 1, run invalid."""
    run_builder.set_workload(producers=1, consumers=1, confirms=True, drain_status="complete")
    t0 = run_builder.meta["t_marks"]["t0_ns"]

    # Publishes for producer 0, seq 0
    run_builder.add_pub_row(seq=0, producer_id=0, t_send_ns=t0, outcome=OUTCOME_ACKED)

    # Delivery row with producer_id 99 (never published!)
    run_builder.add_deliv_row(seq=0, producer_id=99, t_recv_ns=t0 + 100_000)

    run_data = run_builder.build()
    res = account(run_data)

    assert res["unexpected"] == 1

    flags = run_flags(run_data)
    assert "unexpected_messages" in flags
    assert is_valid(flags) is False
