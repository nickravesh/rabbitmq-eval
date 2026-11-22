"""§7.1 A1-A2 (aggregation across repetitions) and the analyze pipeline on synthetic run dirs."""

from __future__ import annotations

import json
from pathlib import Path

import pandas as pd

from rmqbench.metrics.aggregate import aggregate_configs, analyze


def _runs(p99s, valid):
    n = len(p99s)
    return pd.DataFrame({
        "experiment": ["e2"] * n, "config_id": ["c1"] * n, "label": ["classic-1000"] * n,
        "rep": list(range(1, n + 1)), "tool": ["harness"] * n, "queue_type": ["classic"] * n,
        "rate_total_target": [1000] * n, "fault_name": [None] * n,
        "p99_ms": p99s, "valid": valid, "sustainable": [True] * n,
    })


def test_A1_median_not_mean():
    c = aggregate_configs(_runs([10.0, 1000.0, 12.0], [True, True, True])).iloc[0]
    assert c["p99_ms_median"] == 12
    assert c["p99_ms_min"] == 10
    assert c["p99_ms_max"] == 1000


def test_A2_invalid_rep_excluded():
    c = aggregate_configs(_runs([10.0, 1000.0, 12.0], [True, False, True])).iloc[0]
    assert c["n_reps"] == 3
    assert c["n_valid"] == 2
    assert c["p99_ms_max"] == 12
    assert c["p99_ms_median"] == 11


def _write_run(root: Path, rep: int, b) -> None:
    """Materialise a synthetic RunData as a §6.1 run directory."""
    run = b.build()
    d = root / "synth_exp" / "c01_test" / f"rep{rep}"
    d.mkdir(parents=True)
    meta = dict(run.meta)
    meta.update(experiment="synth_exp", config_id="c01_test", run_id=f"synth_exp__c01_test__r{rep:02d}", rep=rep)
    (d / "meta.json").write_text(json.dumps(meta))
    run.pub.to_parquet(d / "producer-0.parquet")
    run.deliv.to_parquet(d / "consumer-0.part0.parquet")
    run.queue.to_csv(d / "queue_samples.csv", index=False)
    run.node.to_csv(d / "node_samples.csv", index=False)
    run.container.to_csv(d / "container_stats.csv", index=False)
    run.workers.to_csv(d / "worker_stats-producer0.csv", index=False)
    (d / "events-orchestrator.jsonl").write_text("")
    (d / "run_complete.json").write_text(json.dumps({"status": "ok", "flags": [], "drain_status": "complete"}))


def test_analyze_end_to_end_on_synthetic_dirs(tmp_path: Path):
    from tests.fixtures.synthetic_run_scenarios import steady_run

    raw = tmp_path / "raw"
    for rep, lat in enumerate([5, 50, 7], start=1):
        _write_run(raw, rep, steady_run(offered=200, warmup_s=2, duration_s=10, latency_ms=lat))
    out = tmp_path / "processed"
    manifest = analyze(raw, out)
    runs = pd.read_csv(out / "runs.csv")
    configs = pd.read_csv(out / "configs.csv")
    assert len(runs) == 3 and runs["valid"].all()
    assert runs["consumed_mean"].tolist() == [200.0, 200.0, 200.0]
    assert configs.loc[0, "p99_ms_median"] == 7.0
    assert manifest["experiments"]["synth_exp"]["valid"] == 3
    assert (out / "analysis_manifest.json").exists()
    # idempotent and raw untouched
    before = sorted(p.name for p in raw.rglob("*"))
    analyze(raw, out)
    assert sorted(p.name for p in raw.rglob("*")) == before
