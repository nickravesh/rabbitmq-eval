"""Phase 5 fault figures (§6.4): timelines per configuration, recovery box plots, reliability table."""

from __future__ import annotations

from pathlib import Path

import pandas as pd

from rmqbench.metrics.aggregate import RECOVERY_COUNTS, reliability_table, recovery_table
from rmqbench.plots.fig_fault import config_name
from rmqbench.plots.registry import render_figures


def _runs() -> pd.DataFrame:
    base = {"topology": "single", "tool": "harness", "status": "ok", "valid": True, "drain_status": "complete",
            "sent": 90000, "acked": 88000, "nacked": 0, "lost": 0, "lost_unconfirmed_mode": None,
            "unknown_delivered": 10, "unknown_undelivered": 1990, "duplicates": 0, "dup_messages": 0,
            "redelivered_rows": 0, "delivery_ratio": 1.0, "outage_s": 25.0, "consume_stall_s": 26.0,
            "t_recovered_s": 30.0, "t_drained_s": 0.0, "no_backlog": True, "never_resumed": False,
            "consume_never_resumed": False, "fault_invisible": False, "never_recovered": False,
            "t_consume_resumed_s": 25.5, "outage_start_s": 0.1, "outage_end_s": 25.1}
    rows = [
        {**base, "run_id": "e5a", "experiment": "e5_broker_crash_single", "config_id": "c01", "fault_name": "broker-crash",
         "label": "classic-persistent_False-confirms_True", "queue_type": "classic", "persistent": False,
         "confirms": True, "lost": 3500, "delivery_ratio": 0.96},
        {**base, "run_id": "e5b", "experiment": "e5_broker_crash_single", "config_id": "c02", "fault_name": "broker-crash",
         "label": "classic-persistent_True-confirms_False", "queue_type": "classic", "persistent": True,
         "confirms": False, "lost": None, "lost_unconfirmed_mode": 400, "delivery_ratio": 0.99,
         "never_resumed": True, "outage_s": None},
        {**base, "run_id": "e7a", "experiment": "e7_consumer_crash_single", "config_id": "c01",
         "fault_name": "consumer-crash", "label": "quorum-consumer-crash", "queue_type": "quorum",
         "persistent": True, "confirms": True, "duplicates": 100, "dup_messages": 100, "redelivered_rows": 100,
         "outage_s": 0.0, "fault_invisible": True, "t_drained_s": None, "no_backlog": False},
    ]
    return pd.DataFrame(rows)


def test_config_name_e5_and_other():
    r = _runs()
    assert config_name(r.iloc[0], multiline=False) == "E5 crash, classic, transient, confirms"
    assert config_name(r.iloc[1], multiline=False) == "E5 crash, classic, persistent, no confirms"
    assert config_name(r.iloc[2], multiline=False) == "E7 consumer crash, quorum"


def test_reliability_and_recovery_tables_carry_phase5_columns():
    runs = _runs()
    rel = reliability_table(runs)
    assert {"lost_unconfirmed_mode_median", "nacked_median", "confirms", "persistent"} <= set(rel.columns)
    row = rel[rel["config_id"] == "c02"].iloc[0]
    assert row["lost_unconfirmed_mode_median"] == 400 and pd.isna(row["lost_median"])
    rec = recovery_table(runs)
    assert "consume_never_resumed" in RECOVERY_COUNTS
    assert int(rec[(rec["experiment"] == "e5_broker_crash_single") & (rec["config_id"] == "c02")]
               ["n_never_resumed"].iloc[0]) == 1


def test_fault_figures_render(tmp_path: Path):
    proc = tmp_path / "processed"
    proc.mkdir()
    runs = _runs()
    runs.to_csv(proc / "runs.csv", index=False)
    reliability_table(runs).to_csv(proc / "reliability.csv", index=False)
    ts = []
    for _, r in runs.iterrows():
        for s in range(-20, 40):
            ts.append({"run_id": r["run_id"], "experiment": r["experiment"], "label": r["label"],
                       "second": s + 45, "t_rel_fault_s": s, "published": 0 if 0 <= s < 20 else 1000,
                       "consumed": 0 if 0 <= s < 25 else 1000, "depth": 5})
    pd.DataFrame(ts).to_csv(proc / "timeseries.csv", index=False)
    out = tmp_path / "fig"
    for fid in ("fig_fault_timeline", "fig_recovery_boxplots", "fig_reliability_table"):
        rows = render_figures(only=fid, processed=proc, out=out)
        assert rows[0]["status"] == "ok", rows
    assert (out / "fig_fault_timeline_e5_broker_crash_single_classic-persistent_False-confirms_True.png").exists()
    assert (out / "fig_fault_timeline_e7_consumer_crash_single_quorum-consumer-crash.svg").exists()
    assert (out / "fig_recovery_boxplots.png").exists()
    assert (out / "fig_reliability_table.svg").exists()


def test_fault_figures_skip_without_fault_runs(tmp_path: Path):
    proc = tmp_path / "processed"
    proc.mkdir()
    pd.DataFrame({"experiment": ["e1_peak_throughput_single"], "label": ["x"]}).to_csv(proc / "runs.csv", index=False)
    rows = render_figures(only="fig_recovery_boxplots", processed=proc, out=tmp_path / "f")
    assert rows[0]["status"].startswith("skipped")
