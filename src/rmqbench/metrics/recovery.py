"""Fault recovery metric calculation: R1 (outage), R2 (resume), R3, and R4 (C1-C6)."""

from __future__ import annotations

from typing import TYPE_CHECKING, Any
import numpy as np
import pandas as pd

if TYPE_CHECKING:
    from rmqbench.metrics.load import RunData


def compute_recovery(run: RunData) -> dict[str, Any] | None:
    """Calculate R1-R4 fault recovery metrics per §5.5 and §7.1 C1-C6."""
    t_marks = run.meta.get("t_marks", {})
    t0_ns = t_marks.get("t0_ns", 0)
    t_f_ns = t_marks.get("t_fault_ns", 0)

    # Check if fault was configured or present in events
    has_fault = False
    if t_f_ns > 0:
        has_fault = True
    elif "spec" in run.meta and run.meta["spec"].get("fault"):
        has_fault = True
    elif not run.events.empty and (run.events["event"] == "t_fault").any():
        has_fault = True

    if not has_fault:
        return None

    if t_f_ns == 0 and not run.events.empty:
        fault_events = run.events[run.events["event"] == "t_fault"]
        if not fault_events.empty:
            t_f_ns = int(fault_events.iloc[0]["t_ns"])

    producers_stop_ns = t_marks.get("producers_stop_ns", int(t0_ns + 105e9))

    pub = run.pub
    deliv = run.deliv

    # 1. Baseline gap G from pre-fault confirms
    pre_fault_conf = pub[(pub["outcome"] == 1) & (pub["t_confirm_ns"] <= t_f_ns) & (pub["t_confirm_ns"] > 0)]
    if len(pre_fault_conf) >= 2:
        conf_times = np.sort(pre_fault_conf["t_confirm_ns"].values)
        gaps_s = np.diff(conf_times) / 1e9
        median_gap_s = float(np.median(gaps_s)) if len(gaps_s) > 0 else 0.001
    else:
        median_gap_s = 0.001
    G_s = max(0.5, 20.0 * median_gap_s)

    # 2. R1: Client Outage Duration
    conf_acked = pub[(pub["outcome"] == 1) & (pub["t_confirm_ns"] > 0)].sort_values("t_confirm_ns")
    before_fault_conf = conf_acked[conf_acked["t_confirm_ns"] <= t_f_ns]
    after_fault_conf = conf_acked[conf_acked["t_confirm_ns"] > t_f_ns]

    t_last_conf_ns = before_fault_conf["t_confirm_ns"].max() if not before_fault_conf.empty else t_f_ns
    outage_start_s = (t_last_conf_ns - t0_ns) / 1e9

    never_resumed = False
    outage_s: float | None = 0.0
    outage_censored_s: float | None = None
    t_publish_resumed_s: float | None = 0.0

    if after_fault_conf.empty:
        never_resumed = True
        outage_s = None
        outage_censored_s = (producers_stop_ns - t_last_conf_ns) / 1e9
        t_publish_resumed_s = None
    else:
        t_first_conf_after_ns = after_fault_conf["t_confirm_ns"].min()
        gap_after_s = (t_first_conf_after_ns - t_last_conf_ns) / 1e9
        if gap_after_s < G_s:
            outage_s = 0.0
            t_publish_resumed_s = 0.0
        else:
            outage_s = gap_after_s
            t_publish_resumed_s = (t_first_conf_after_ns - t_f_ns) / 1e9

    # 3. R2: Consumer Stall Duration
    consume_stall_s: float | None = 0.0
    t_consume_resumed_s: float | None = 0.0
    no_dip = False

    if not deliv.empty:
        first_deliv = deliv[deliv["redelivered"] == False].sort_values("t_recv_ns")
        before_deliv = first_deliv[first_deliv["t_recv_ns"] <= t_f_ns]
        after_deliv = first_deliv[first_deliv["t_recv_ns"] > t_f_ns]

        if not before_deliv.empty and not after_deliv.empty:
            t_last_recv = before_deliv["t_recv_ns"].max()
            t_first_recv_after = after_deliv["t_recv_ns"].min()
            stall_s = (t_first_recv_after - t_last_recv) / 1e9
            if stall_s >= G_s:
                consume_stall_s = (t_first_recv_after - t_f_ns) / 1e9
                t_consume_resumed_s = (t_first_recv_after - t_f_ns) / 1e9
            else:
                consume_stall_s = 0.0
                t_consume_resumed_s = 0.0
                no_dip = True
        elif before_deliv.empty and after_deliv.empty:
            no_dip = True
        elif after_deliv.empty:
            consume_stall_s = (producers_stop_ns - t_f_ns) / 1e9
            t_consume_resumed_s = None
    else:
        no_dip = True

    # 4. R3: Throughput Recovery Time (return to 0.9 * baseline)
    never_recovered = False
    t_recovered_s: float | None = 0.0

    if not deliv.empty:
        first_deliv = deliv[deliv["redelivered"] == False]
        # Pre-fault rate B over last 10s before fault
        pre_deliv = first_deliv[(first_deliv["t_recv_ns"] < t_f_ns) & (first_deliv["t_recv_ns"] >= t_f_ns - int(10e9))]
        B = len(pre_deliv) / 10.0 if not pre_deliv.empty else 100.0

        # Post-fault deliveries before publishes end
        max_pub_t = pub["t_send_ns"].max() if not pub.empty else producers_stop_ns
        t_end_post_ns = min(producers_stop_ns, max_pub_t)
        post_deliv = first_deliv[(first_deliv["t_recv_ns"] >= t_f_ns) & (first_deliv["t_recv_ns"] <= t_end_post_ns + int(1e9))]
        total_post_s = max(1, int(np.ceil((t_end_post_ns - t_f_ns) / 1e9)))

        # Compute per-second rate post-fault
        post_counts = {s: 0 for s in range(total_post_s)}
        if not post_deliv.empty:
            post_sec = (post_deliv["t_recv_ns"] - t_f_ns) // int(1e9)
            for s, c in post_sec.value_counts().items():
                if s in post_counts:
                    post_counts[s] = c

        # Check if rate stayed below 0.9 * B for at least ceil(G_s) consecutive seconds or if there was a confirm/consume stall >= G_s
        had_dip = (outage_s is not None and outage_s >= G_s) or (consume_stall_s is not None and consume_stall_s >= G_s)
        if not had_dip:
            # Check for sustained throughput drop >= max(2, int(ceil(G_s))) seconds
            sustained_drop = 0
            required_drop_s = max(2, int(np.ceil(G_s)))
            for s in range(total_post_s):
                if post_counts.get(s, 0) < 0.9 * B:
                    sustained_drop += 1
                    if sustained_drop >= required_drop_s:
                        had_dip = True
                        break
                else:
                    sustained_drop = 0

        if not had_dip and not never_resumed:
            no_dip = True
            t_recovered_s = 0.0
            outage_s = 0.0
        else:
            no_dip = False
            # Find first second where rate recovers to >= 0.9 * B
            recovered_sec = None
            stall_offset = int(np.floor(consume_stall_s or 0.0))
            for s in range(stall_offset, total_post_s):
                if post_counts.get(s, 0) >= 0.9 * B:
                    recovered_sec = s
                    break

            if recovered_sec is not None and not never_resumed:
                t_recovered_s = float(recovered_sec)
                never_recovered = False
            else:
                never_recovered = True
                t_recovered_s = None
    elif never_resumed:
        never_recovered = True
        t_recovered_s = None

    # 5. R4: Queue Backlog Drained Time
    no_backlog = False
    t_drained_s: float | None = 0.0

    if not run.queue.empty:
        post_q = run.queue[run.queue["t_ns"] >= t_f_ns].sort_values("t_ns")
        if post_q.empty or (post_q["messages_ready"] == 0.0).all():
            no_backlog = True
            t_drained_s = 0.0
        else:
            # Look for first time ready returned to 0 after rising
            had_rise = (post_q["messages_ready"] > 0).any()
            if not had_rise:
                no_backlog = True
                t_drained_s = 0.0
            else:
                zero_after_rise = post_q[(post_q["t_ns"] > t_f_ns + int(1e9)) & (post_q["messages_ready"] == 0.0)]
                if not zero_after_rise.empty:
                    t_zero_ns = zero_after_rise.iloc[0]["t_ns"]
                    t_drained_s = (t_zero_ns - t_f_ns) / 1e9
                else:
                    t_drained_s = None
    else:
        no_backlog = True

    # 6. Fault invisible summary
    fault_invisible = bool((outage_s == 0.0) and no_dip and (no_backlog or t_drained_s == 0.0))

    return {
        "outage_start": outage_start_s,
        "outage_s": outage_s,
        "outage_censored_s": outage_censored_s,
        "t_publish_resumed_s": t_publish_resumed_s,
        "consume_stall_s": consume_stall_s,
        "t_consume_resumed_s": t_consume_resumed_s,
        "t_recovered_s": t_recovered_s,
        "t_drained_s": t_drained_s,
        "never_resumed": never_resumed,
        "never_recovered": never_recovered,
        "no_dip": no_dip,
        "no_backlog": no_backlog,
        "fault_invisible": fault_invisible,
    }
