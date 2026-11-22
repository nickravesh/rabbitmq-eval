"""Reliability accounting: confirmed_delivered, lost, duplicated, and unconfirmed (R1-R7)."""

from __future__ import annotations

from typing import TYPE_CHECKING, Any
import pandas as pd

if TYPE_CHECKING:
    from rmqbench.metrics.load import RunData


def account(run: RunData) -> dict[str, Any]:
    """Calculate comprehensive message accounting buckets per §5.3 and §7.1 R1-R7."""
    pub = run.pub
    deliv = run.deliv
    meta = run.meta
    workload = meta.get("spec", {}).get("workload", {})
    confirms = workload.get("confirms", True)
    consumers = workload.get("consumers", 1)
    drain_status = meta.get("drain_status", "complete")

    sent = int(len(pub))
    acked = int((pub["outcome"] == 1).sum()) if not pub.empty else 0
    nacked = int((pub["outcome"] == 2).sum()) if not pub.empty else 0
    unknown = int((pub["outcome"] == 3).sum()) if not pub.empty else 0
    unconfirmed = int((pub["outcome"] == 4).sum()) if not pub.empty else 0
    returned = int((pub["outcome"] == 5).sum()) if not pub.empty else 0

    deliv_len = int(len(deliv))
    if deliv_len > 0:
        deliv_pairs = list(zip(deliv["producer_id"], deliv["seq"]))
        distinct_deliv_set = set(deliv_pairs)
        delivered_distinct = len(distinct_deliv_set)
        duplicates = deliv_len - delivered_distinct

        # Count distinct messages that appeared more than once
        pair_counts = pd.Series(deliv_pairs).value_counts()
        dup_messages = int((pair_counts > 1).sum())
    else:
        distinct_deliv_set = set()
        delivered_distinct = 0
        duplicates = 0
        dup_messages = 0

    pub_set = set(zip(pub["producer_id"], pub["seq"])) if not pub.empty else set()
    acked_set = (
        set(zip(pub[pub["outcome"] == 1]["producer_id"], pub[pub["outcome"] == 1]["seq"]))
        if not pub.empty
        else set()
    )
    unknown_set = (
        set(zip(pub[pub["outcome"] == 3]["producer_id"], pub[pub["outcome"] == 3]["seq"]))
        if not pub.empty
        else set()
    )
    nacked_set = (
        set(zip(pub[pub["outcome"] == 2]["producer_id"], pub[pub["outcome"] == 2]["seq"]))
        if not pub.empty
        else set()
    )

    unexpected = len(distinct_deliv_set - pub_set)
    unknown_delivered = len(distinct_deliv_set & unknown_set)
    unknown_undelivered = len(unknown_set - distinct_deliv_set)
    nack_but_delivered = len(distinct_deliv_set & nacked_set)
    nacked_undelivered = len(nacked_set - distinct_deliv_set)

    lost: int | None
    lost_unconfirmed_mode: int | None = None
    delivery_ratio: float | None

    if not confirms:
        lost = None
        lost_unconfirmed_mode = sent - delivered_distinct
        delivery_ratio = (delivered_distinct / sent) if sent > 0 else 1.0
    else:
        if drain_status != "complete":
            lost = None
            delivery_ratio = None
        else:
            lost = len(acked_set - distinct_deliv_set)
            delivery_ratio = (delivered_distinct / acked) if acked > 0 else 1.0

    # Out of order calculation: defined only for single consumer
    out_of_order: int | None = None
    if consumers == 1 and not deliv.empty:
        sorted_deliv = deliv.sort_values("t_recv_ns")
        ooo_count = 0
        max_seq = -1
        for s in sorted_deliv["seq"]:
            if s < max_seq:
                ooo_count += 1
            else:
                max_seq = s
        out_of_order = ooo_count

    return {
        "sent": sent,
        "acked": acked,
        "nacked": nacked,
        "unknown": unknown,
        "unconfirmed": unconfirmed,
        "returned": returned,
        "delivered_distinct": delivered_distinct,
        "duplicates": duplicates,
        "dup_messages": dup_messages,
        "lost": lost,
        "lost_unconfirmed_mode": lost_unconfirmed_mode,
        "delivery_ratio": delivery_ratio,
        "unexpected": unexpected,
        "unknown_delivered": unknown_delivered,
        "unknown_undelivered": unknown_undelivered,
        "nack_but_delivered": nack_but_delivered,
        "nacked_undelivered": nacked_undelivered,
        "out_of_order": out_of_order,
    }
