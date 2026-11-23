"""Hand-constructed synthetic runs for the §7.1 metric tests (no Docker).

All times are given in *relative seconds* and converted with ``ns(t)`` against the builder's t0.
"""

from __future__ import annotations

import numpy as np

from tests.fixtures.synthetic_run_builder import (
    OUTCOME_ACKED,
    OUTCOME_UNCONFIRMED, OUTCOME_UNKNOWN,
    SyntheticRunBuilder,
)

T0 = 1_000_000_000_000  # builder default t_start_ns


def ns(t_rel_s: float) -> int:
    return T0 + int(round(t_rel_s * 1e9))


def steady_run(
    offered: float = 1000.0,
    consumed: float | None = None,
    latency_ms: float = 100.0,
    warmup_s: float = 15.0,
    duration_s: float = 60.0,
    depth_growth: float = 0.0,
    error_fraction: float = 0.0,
    rate_total: float | None = None,
    run_id: str = "steady",
) -> SyntheticRunBuilder:
    """Steady run at ``offered`` msg/s for warmup+duration seconds.

    ``consumed`` msg/s of the messages are delivered (first deliveries) at constant latency;
    the depth series grows linearly by ``depth_growth`` over W; ``error_fraction`` of the
    publishes (spread evenly) are UNKNOWN.
    """
    b = SyntheticRunBuilder(run_id)
    b.set_workload(rate_total=rate_total if rate_total is not None else offered,
                   warmup_s=warmup_s, duration_s=duration_s)
    total_s = warmup_s + duration_s
    n = int(round(offered * total_s))
    step = 1.0 / offered
    every_err = int(round(1 / error_fraction)) if error_fraction > 0 else 0
    keep = (consumed if consumed is not None else offered) / offered
    acc = 0.0
    for i in range(n):
        t = i * step
        bad = every_err and (i % every_err == every_err - 1)
        b.add_pub_row(seq=i, t_intended_ns=ns(t), t_send_ns=ns(t),
                      t_confirm_ns=0 if bad else ns(t + 0.002),
                      outcome=OUTCOME_UNKNOWN if bad else OUTCOME_ACKED)
        acc += keep
        if acc >= 1.0 - 1e-9:
            acc -= 1.0
            b.add_deliv_row(seq=i, t_send_ns=ns(t), t_recv_ns=ns(t + latency_ms / 1000.0))
    for k in range(int(total_s) + 1):
        frac = min(max((k - warmup_s) / duration_s, 0.0), 1.0)
        b.add_queue_sample(t_ns=ns(k + 0.5), messages_ready=depth_growth * frac)
    return b


def fault_run_c1() -> SyntheticRunBuilder:
    """C1 of §7.1: fault at 45 s, outage until 51.5 s, consume stall 45 -> 52 s, producers stop at 105 s."""
    b = SyntheticRunBuilder("c1")
    b.set_fault(t_fault_s=45.0, t_stop_s=105.0, t_drain_s=110.0)
    seq = 0
    # publishes: 100/s; confirmed 10 ms later; the last confirm before the stall lands at 45.00
    for i in range(0, 4500):  # sends 0.00 .. 44.99
        t = i / 100
        b.add_pub_row(seq=seq, t_intended_ns=ns(t), t_send_ns=ns(t), t_confirm_ns=ns(t + 0.01), outcome=OUTCOME_ACKED)
        seq += 1
    for i in range(0, 21):  # sends 45.00 .. 45.20 never confirmed
        t = 45.0 + i / 100
        b.add_pub_row(seq=seq, t_intended_ns=ns(t), t_send_ns=ns(t), t_confirm_ns=0, outcome=OUTCOME_UNKNOWN)
        seq += 1
    for i in range(0, 5360):  # sends resume at 51.40; first confirm at 51.50
        t = 51.4 + i / 100
        if t >= 105.0:
            break
        b.add_pub_row(seq=seq, t_intended_ns=ns(t), t_send_ns=ns(t), t_confirm_ns=ns(t + 0.1), outcome=OUTCOME_ACKED)
        seq += 1
    b.add_event(ns(45.2), "connection_lost", src="producer0")
    b.add_event(ns(51.3), "connection_restored", src="producer0")
    # first deliveries: 100/s up to 45.00, nothing until 52, 200/s during [52, 57), 100/s after
    d = 0
    times = [(j + 1) / 100 for j in range(4500)]
    times += [52 + j / 200 for j in range(1000)]
    times += [57 + j / 100 for j in range(5000)]
    for t in times:
        b.add_deliv_row(seq=d, t_send_ns=ns(t - 0.005), t_recv_ns=ns(t))
        d += 1
    # depth: 0 until 45, rises 100/s to 700 at 52, falls 140/s to 0 at 57
    for k in range(0, 111):
        if k <= 45:
            depth = 0
        elif k <= 52:
            depth = 100 * (k - 45)
        elif k <= 57:
            depth = 700 - 140 * (k - 52)
        else:
            depth = 0
        b.add_queue_sample(t_ns=ns(k), messages_ready=depth)
    return b


def fault_run_continuous(
    confirm_rate: float = 100.0,
    gap_after_fault: tuple[float, float] | None = None,
    confirms_stop_at: float | None = None,
    consumed_after_fault: float | None = None,
    stop_offset_s: float = 0.0,
    confirms_off: bool = False,
) -> SyntheticRunBuilder:
    """Fault at 45 s, producers stop at 105 s; steady sends/confirms/deliveries at ``confirm_rate``.

    ``gap_after_fault=(a, b)``: no sends/confirms/deliveries in [a, b).
    ``confirms_stop_at``: sends continue but are UNKNOWN from that time on.
    ``consumed_after_fault``: delivery rate after the fault (default: unchanged).
    ``stop_offset_s``: producers stop this much after 105 s (a real t_stop is never on a bin edge).
    """
    b = SyntheticRunBuilder("cx")
    b.set_fault(t_fault_s=45.0, t_stop_s=105.0 + stop_offset_s, t_drain_s=110.0)
    step = 1.0 / confirm_rate
    n = int(round(105.0 * confirm_rate))
    d_acc = 0.0
    for i in range(n):
        t = i * step
        if gap_after_fault and gap_after_fault[0] <= t < gap_after_fault[1]:
            continue
        unconfirmed = confirms_stop_at is not None and t >= confirms_stop_at
        if confirms_off:
            b.add_pub_row(seq=i, t_intended_ns=ns(t), t_send_ns=ns(t), t_confirm_ns=0, outcome=OUTCOME_UNCONFIRMED)
        else:
            b.add_pub_row(seq=i, t_intended_ns=ns(t), t_send_ns=ns(t),
                          t_confirm_ns=0 if unconfirmed else ns(t + step),  # last pre-fault confirm at 45.0
                          outcome=OUTCOME_UNKNOWN if unconfirmed else OUTCOME_ACKED)
        if consumed_after_fault is not None and t >= 45.0:
            d_acc += consumed_after_fault / confirm_rate
            if d_acc < 1.0:
                continue
            d_acc -= 1.0
        b.add_deliv_row(seq=i, t_send_ns=ns(t), t_recv_ns=ns(t + 0.0008))
    for k in range(0, 111):
        b.add_queue_sample(t_ns=ns(k + 0.5), messages_ready=0)
    return b


def latencies_1_to(n: int) -> np.ndarray:
    return np.arange(1, n + 1, dtype=float)
