"""Per-message reliability accounting (§5.3), judged after the drain."""

from __future__ import annotations

from typing import TYPE_CHECKING, Any

import pandas as pd

from rmqbench.metrics.load import (
    OUTCOME_ACKED,
    OUTCOME_NACKED,
    OUTCOME_RETURNED,
    OUTCOME_UNCONFIRMED,
    OUTCOME_UNKNOWN,
    config_of,
    first_deliveries,
)

if TYPE_CHECKING:
    from rmqbench.metrics.load import RunData

KEY = ["producer_id", "seq"]


def consumer_unexpected(run: RunData) -> int:
    """Bad-magic / foreign-run_tag messages counted by the consumers (meta.workers.counters)."""
    counters = (run.meta.get("workers") or {}).get("counters") or {}
    return int(sum(int(v.get("unexpected") or 0) for k, v in counters.items() if k.startswith("consumer-")))


def delivery_counts(run: RunData) -> pd.DataFrame:
    """Publish rows joined with count(m) = number of delivery rows of the message."""
    pub = run.pub[KEY + ["outcome"]]
    if run.deliv.empty:
        return pub.assign(count=0)
    counts = run.deliv.groupby(KEY).size().rename("count").reset_index()
    j = pub.merge(counts, on=KEY, how="left")
    j["count"] = j["count"].fillna(0).astype("int64")
    return j


def out_of_order(run: RunData) -> int | None:
    """§5.3 out_of_order; ``None`` unless every queue has exactly one consumer and no consumer crashed."""
    cfg = config_of(run)
    n_consumers = int((cfg.get("workload") or {}).get("consumers", 1))
    n_queues = int((cfg.get("queue") or {}).get("count", 1))
    crashed = (not run.events.empty) and bool((run.events["event"] == "crash_injected").any())
    if n_consumers != n_queues or crashed:
        return None
    fd = first_deliveries(run.deliv)
    fd = fd[~fd["redelivered"].astype(bool)]
    total = 0
    for _, g in fd.sort_values("t_recv_ns", kind="stable").groupby("producer_id", sort=False):
        seqs = g["seq"].to_numpy().astype("int64")
        if seqs.size < 2:
            continue
        running_max = pd.Series(seqs).cummax().shift(1).to_numpy()
        total += int((seqs[1:] < running_max[1:]).sum())
    return total


def account(run: RunData) -> dict[str, Any]:
    """All reliability buckets of §5.3 for the whole run (warm-up included)."""
    cfg = config_of(run)
    workload = cfg.get("workload") or {}
    confirms = bool(workload.get("confirms", True))
    drain_complete = run.meta.get("drain_status") == "complete"

    j = delivery_counts(run)
    oc = j["outcome"]
    cnt = j["count"]
    delivered = cnt >= 1

    sent = int(len(j))
    acked = int((oc == OUTCOME_ACKED).sum())
    nacked = int((oc == OUTCOME_NACKED).sum())
    unknown = int((oc == OUTCOME_UNKNOWN).sum())
    unconfirmed = int((oc == OUTCOME_UNCONFIRMED).sum())
    returned = int((oc == OUTCOME_RETURNED).sum())

    # Delivery rows whose key is not in the publish log, plus consumer-rejected messages.
    if run.deliv.empty:
        unknown_rows = 0
    else:
        m = run.deliv[KEY].merge(run.pub[KEY].drop_duplicates(), on=KEY, how="left", indicator=True)
        unknown_rows = int((m["_merge"] == "left_only").sum())
    unexpected = unknown_rows + consumer_unexpected(run)

    lost: int | None = None
    lost_unconfirmed_mode: int | None = None
    delivery_ratio: float | None = None
    delivered_distinct = int(delivered.sum())
    if drain_complete:
        if confirms:
            lost = int(((oc == OUTCOME_ACKED) & ~delivered).sum())
            delivery_ratio = (acked - lost) / acked if acked else None
        else:
            lost_unconfirmed_mode = int(((oc == OUTCOME_UNCONFIRMED) & ~delivered).sum())
            delivery_ratio = delivered_distinct / sent if sent else None

    return {
        "sent": sent,
        "acked": acked,
        "nacked": nacked,
        "unknown": unknown,
        "unconfirmed": unconfirmed,
        "returned": returned,
        "delivered_distinct": delivered_distinct,
        "lost": lost,
        "lost_unconfirmed_mode": lost_unconfirmed_mode,
        "unknown_delivered": int(((oc == OUTCOME_UNKNOWN) & delivered).sum()),
        "unknown_undelivered": int(((oc == OUTCOME_UNKNOWN) & ~delivered).sum()),
        "nack_but_delivered": int(((oc == OUTCOME_NACKED) & delivered).sum()),
        "nacked_undelivered": int(((oc == OUTCOME_NACKED) & ~delivered).sum()),
        "duplicates": int((cnt - 1).clip(lower=0).sum()),
        "dup_messages": int((cnt >= 2).sum()),
        "max_count": int(cnt.max()) if sent else 0,
        "redelivered_rows": int(run.deliv["redelivered"].astype(bool).sum()) if not run.deliv.empty else 0,
        "unexpected": unexpected,
        "out_of_order": out_of_order(run),
        "delivery_ratio": delivery_ratio,
        "drain_status": run.meta.get("drain_status"),
    }
