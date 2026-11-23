"""Recovery metrics for fault runs (§5.5): R1 outage, R2 consume resume, R3 throughput recovery,
R4 backlog drained, plus client_reconnect_s."""

from __future__ import annotations

from typing import TYPE_CHECKING, Any

import numpy as np

from rmqbench.metrics.load import (
    NS,
    OUTCOME_ACKED,
    OUTCOME_NACKED,
    OUTCOME_RETURNED,
    OUTCOME_UNCONFIRMED,
    OUTCOME_UNKNOWN,
    first_deliveries,
    queue_depth,
    run_times,
)

if TYPE_CHECKING:
    from rmqbench.metrics.load import RunData

PRE_FAULT_S = 20


def gap_threshold_ns(times_ns: np.ndarray, p_start: int, t_f: int) -> int:
    """max(0.5 s, 20 x median gap between consecutive sorted times inside P = [t_f - 20 s, t_f))."""
    inside = np.sort(times_ns[(times_ns >= p_start) & (times_ns < t_f)])
    med = float(np.median(np.diff(inside))) if inside.size >= 2 else 0.0
    return int(max(0.5 * NS, 20.0 * med))


def largest_gap(
    times_ns: np.ndarray,
    sentinel: int,
    t_f: int,
    threshold: int,
    start_before: int | None = None,
) -> tuple[int, int, bool] | None:
    """Largest consecutive pair (a, b) of sorted times + sentinel with b > t_f and b - a > threshold.

    ``start_before``: only pairs whose start a lies before this instant count (R2 uses t_stop - G_c:
    consumption must stop while producers still run for longer than G_c; the quiet tail between the
    last delivery and t_drain is not a stall; DEV-005).
    Returns (a, b, b_is_sentinel) or None.
    """
    pts = np.sort(times_ns[times_ns < sentinel])
    pts = np.append(pts, sentinel)
    if pts.size < 2:
        return None
    a, b = pts[:-1], pts[1:]
    mask = (b > t_f) & ((b - a) > threshold)
    if start_before is not None:
        mask &= a < start_before
    if not mask.any():
        return None
    lengths = np.where(mask, b - a, -1)
    i = int(np.argmax(lengths))  # first maximum
    return int(a[i]), int(b[i]), i == len(b) - 1


def compute_recovery(run: RunData) -> dict[str, Any] | None:
    """Recovery record of a fault run; ``None`` when the run has no fault."""
    from rmqbench.metrics.reliability import account
    from rmqbench.metrics.throughput import bin_rates

    t = run_times(run)
    if t.t_f is None:
        return None
    t_f, t_stop = t.t_f, t.t_stop
    t_drain = t.t_drain if t.t_drain is not None else t_stop
    p_start = t_f - PRE_FAULT_S * NS
    pub = run.pub
    ev = run.events

    rec: dict[str, Any] = {
        "t_f_rel_s": t.rel(t_f),
        "fault_invisible": False,
        "never_resumed": False,
        "outage_start_s": None,
        "outage_end_s": None,
        "outage_s": None,
        "outage_censored_s": None,
        "t_publish_resumed_s": None,
        "consume_stall_s": 0.0,
        "t_consume_resumed_s": None,
        "consume_never_resumed": False,
        "no_dip": False,
        "never_recovered": False,
        "t_recovered_s": None,
        "no_backlog": False,
        "t_drained_s": None,
        "client_reconnect_s": None,
    }

    # ---------------------------------------------------------------- R1 client-visible outage
    acked = pub[pub["outcome"] == OUTCOME_ACKED]
    confirms = acked["t_confirm_ns"].to_numpy(np.int64)
    G = gap_threshold_ns(confirms, p_start, t_f)
    rec["G_s"] = G / NS

    # Confirms off: R1 is defined on confirm times, so it does not apply (DEV-014). The fields stay
    # null (not "never resumed"); client_reconnect_s and R2-R4 still describe the fault.
    r1_applicable = not (acked.empty and bool((pub["outcome"] == OUTCOME_UNCONFIRMED).any()))
    rec["r1_applicable"] = r1_applicable
    candidates: list[int] = []
    if not r1_applicable:
        rec["fault_invisible"] = None
        rec["never_resumed"] = None
    elif not ev.empty:
        lost_ev = ev[(ev["event"] == "connection_lost") & (ev["t_ns"] >= t_f)]
        if not lost_ev.empty:
            candidates.append(int(lost_ev["t_ns"].min()))
    bad = pub[pub["outcome"].isin([OUTCOME_NACKED, OUTCOME_UNKNOWN, OUTCOME_RETURNED]) & (pub["t_send_ns"] >= t_f)]
    if not bad.empty:
        candidates.append(int(bad["t_send_ns"].min()))
    first_failure = min(candidates) if candidates else None

    gap = largest_gap(confirms, t_stop, t_f, G) if r1_applicable else None
    gap_start = gap[0] if gap else None
    starts = [x for x in (first_failure, gap_start) if x is not None]
    if not r1_applicable:
        pass
    elif not starts:
        rec["fault_invisible"] = True
        rec["outage_s"] = 0.0
    else:
        outage_start = min(starts)
        rec["outage_start_s"] = (outage_start - t_f) / NS
        after = acked[(acked["t_send_ns"] >= outage_start) & (acked["t_confirm_ns"] > outage_start)]
        never = after.empty or (gap is not None and gap[2] and gap_start == outage_start)
        if never:
            rec["never_resumed"] = True
            rec["outage_censored_s"] = (t_stop - outage_start) / NS
        else:
            outage_end = int(after["t_confirm_ns"].min())
            rec["outage_end_s"] = (outage_end - t_f) / NS
            rec["outage_s"] = (outage_end - outage_start) / NS
            rec["t_publish_resumed_s"] = (outage_end - t_f) / NS

    # ---------------------------------------------------------------- R2 consume resume
    fd = first_deliveries(run.deliv)["t_recv_ns"].to_numpy(np.int64)
    Gc = gap_threshold_ns(fd, p_start, t_f)
    rec["G_c_s"] = Gc / NS
    cgap = largest_gap(fd, t_drain, t_f, Gc, start_before=t_stop - Gc)
    if cgap is not None:
        a, b, is_sentinel = cgap
        rec["consume_stall_s"] = (b - a) / NS
        if is_sentinel:
            rec["consume_never_resumed"] = True
        else:
            rec["t_consume_resumed_s"] = (b - t_f) / NS

    # ---------------------------------------------------------------- R3 throughput recovery
    consumed = bin_rates(run)["consumed"].to_numpy()
    t_f_rel = t.rel(t_f)
    t_stop_rel = t.rel(t_stop)
    p_lo = t_f_rel - PRE_FAULT_S
    p_bins = [k for k in range(len(consumed)) if k >= p_lo and k + 1 <= t_f_rel]
    B = float(np.median(consumed[p_bins])) if p_bins else 0.0
    rec["B_msg_s"] = B
    level = 0.9 * B
    d = None
    for k in range(max(0, int(np.floor(t_f_rel))), len(consumed)):
        if k + 1 > t_stop_rel:  # the dip bin must end by t_stop, like the recovery bins (DEV-013)
            break
        if consumed[k] < level:
            d = k
            break
    if d is None:
        rec["no_dip"] = True
        rec["t_recovered_s"] = 0.0
    else:
        found = None
        # bins k..k+4 must lie fully inside [t_f_rel, t_stop_rel)
        for k in range(d + 1, len(consumed) - 4):
            if k + 5 > t_stop_rel:
                break
            if k < t_f_rel:
                continue
            if all(consumed[k + i] >= level for i in range(5)):
                found = k
                break
        if found is None:
            rec["never_recovered"] = True
        else:
            rec["t_recovered_s"] = found - t_f_rel

    # ---------------------------------------------------------------- R4 backlog drained
    depth = queue_depth(run)
    if not depth.empty:
        pre = depth[(depth["t_ns"] >= p_start) & (depth["t_ns"] < t_f)]["depth"]
        p_depth = float(np.median(pre)) if len(pre) else 0.0
        threshold = p_depth + max(10.0, 0.02 * B)
        post = depth[depth["t_ns"] >= t_f].reset_index(drop=True)
        if post.empty or not (post["depth"] > threshold).any():
            rec["no_backlog"] = True
            rec["t_drained_s"] = 0.0
        else:
            peak_i = int(post["depth"].to_numpy().argmax())
            below = (post["depth"] <= threshold).to_numpy()
            for i in range(peak_i + 1, len(post) - 2):
                if below[i] and below[i + 1] and below[i + 2]:
                    rec["t_drained_s"] = (int(post["t_ns"].iloc[i]) - t_f) / NS
                    break
    else:
        rec["no_depth_samples"] = True

    # ---------------------------------------------------------------- client reconnect (context)
    if not ev.empty and (ev[(ev["event"] == "connection_lost") & (ev["t_ns"] >= t_f)]).shape[0]:
        restored = ev[(ev["event"] == "connection_restored") & (ev["t_ns"] >= t_f)]
        if not restored.empty:
            rec["client_reconnect_s"] = (int(restored["t_ns"].min()) - t_f) / NS

    acc = account(run)
    for k in ("lost", "unknown", "duplicates", "delivery_ratio"):
        rec[k] = acc[k]
    return rec
