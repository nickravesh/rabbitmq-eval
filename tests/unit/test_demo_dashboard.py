"""§6.7 demo dashboard: state from a run's files at a time cursor (shared by live and replay)."""

from __future__ import annotations

import json
from pathlib import Path

import pandas as pd

from rmqbench.demo import NS, _cum_to_delta, read_state, render, sparkline


def _run(d: Path) -> None:
    t0 = 1_000 * NS
    ev = [("run_start", 0), ("env_reset_done", 0.5), ("t_start", 1), ("warmup_end", 6), ("t_fault", 10),
           ("producers_stop", 30), ("drain_done", 33), ("run_end", 34)]
    with (d / "events-orchestrator.jsonl").open("w") as f:
        for name, s in ev:
            f.write(json.dumps({"t_ns": t0 + int(s * NS), "src": "orchestrator", "event": name, "data": {}}) + "\n")
        f.write(json.dumps({"t_ns": t0 + 10 * NS, "src": "orchestrator", "event": "fault_step",
                            "data": {"action": "kill", "target": "rabbit3"}}) + "\n")
    (d / "meta.json").write_text(json.dumps({"run_id": "r", "config": {"queue": {"type": "quorum"}}}))
    rows = []
    acked = 0
    delivered = 0
    for k in range(1, 30):
        t = t0 + NS + k * NS
        sec = k  # seconds since t_start
        rate = 0 if 10 <= sec < 15 else 100   # outage from the fault (t_start + 9 s ... ) for 5 s
        acked += rate
        delivered += rate
        rows.append({"t_ns": t, "role": "producer", "worker_id": 0, "sent": acked, "acked": acked, "nacked": 0,
                     "unknown": 0, "delivered": None, "redelivered": None, "lat_p50_ms": None, "lat_p99_ms": None})
        # consumer 0 restarts at second 20: its cumulative counter starts again from 0
        rows.append({"t_ns": t, "role": "consumer", "worker_id": 0, "sent": None, "acked": None, "nacked": None,
                     "unknown": None, "delivered": delivered if sec < 20 else delivered - acked_at_19(),
                     "redelivered": 0 if sec < 20 else 100, "lat_p50_ms": 1.0, "lat_p99_ms": 5.0 + sec})
    pd.DataFrame(rows).to_csv(d / "worker_stats-all.csv", index=False)
    pd.DataFrame([{"t_ns": t0 + 9 * NS, "node": n, "ok": True, "running": True} for n in ("rabbit1", "rabbit3")]
                 + [{"t_ns": t0 + 12 * NS, "node": "rabbit3", "ok": False, "running": False}]
                 ).to_csv(d / "node_samples.csv", index=False)
    pd.DataFrame([{"t_ns": t0 + 9 * NS, "ok": True, "leader_or_node": "rabbit3"}]).to_csv(
        d / "queue_samples.csv", index=False)


def acked_at_19() -> int:
    return 100 * (19 - 5)  # 19 seconds at 100/s minus the 5 outage seconds


def test_sparkline_and_restart_delta():
    assert sparkline([0, 50, 100], 100) == "·▅█"
    s = _cum_to_delta(pd.DataFrame({"x": [10, 20, 5, 15]}), "x")
    assert s.tolist() == [10, 10, 5, 10]


def test_state_at_cursor(tmp_path: Path):
    _run(tmp_path)
    t0 = 1_000 * NS
    st = read_state(tmp_path, t0 + 13 * NS)          # during the outage
    assert st.phase == "FAULT" and st.since_fault_s == 3.0
    assert st.outage_open and st.outage_start_s == 0.0
    assert ("rabbit3", False, "(was leader)") in st.nodes
    st = read_state(tmp_path, t0 + 34 * NS)          # after the run
    assert st.done and not st.outage_open and st.outage_s == 5.0
    assert st.counters["acked"] == acked_at_19() + 100 * 10
    assert st.counters["delivered"] == st.counters["acked"]    # the restart did not double count
    assert st.counters["redelivered"] == 100
    assert st.p50_ms == 1.0 and st.p99_ms == 5.0 + 29
    render(st, "t", summary={"outage_s": 5.0, "lost": 0, "delivery_ratio": 1.0})  # renders without error
