"""Cross-check evaluation (§7.3) and the E2 figure prototype (§6.3/§6.4) on synthetic tables."""

from __future__ import annotations

from pathlib import Path

import pandas as pd

from rmqbench.crosscheck import evaluate, write_markdown
from rmqbench.plots.registry import render_figures


def _runs(h_rate: float, p_rate: float, h_p50: float, p_p50_us: float) -> pd.DataFrame:
    rows = []
    for qt in ("classic", "quorum"):
        for _ in range(3):
            rows.append({"experiment": "crosscheck_harness_single", "queue_type": qt, "valid": True,
                         "consumed_mean": h_rate, "p50_ms": h_p50, "recv_rate_mean": None,
                         "perftest_lat_median_us": None, "flags": ""})
            rows.append({"experiment": "crosscheck_perftest_single", "queue_type": qt, "valid": True,
                         "consumed_mean": p_rate, "p50_ms": None, "recv_rate_mean": p_rate,
                         "perftest_lat_median_us": p_p50_us, "flags": ""})
    return pd.DataFrame(rows)


def test_crosscheck_pass_within_tolerances(tmp_path: Path):
    res = evaluate(_runs(1990, 2001, 0.6, 150), None)  # 0.55 % rate, |0.6-0.15| = 0.45 <= max(1, 0.045)
    assert res["pass"] and all(c["pass"] for c in res["cases"])
    write_markdown(res, tmp_path / "cc.md")
    assert "PASS" in (tmp_path / "cc.md").read_text()


def test_crosscheck_fails_on_rate():
    res = evaluate(_runs(1880, 2001, 0.6, 150), None)  # 6 % low
    assert not res["pass"] and not res["cases"][0]["rate_pass"]


def test_crosscheck_fails_on_p50():
    res = evaluate(_runs(2000, 2001, 5.0, 2000), None)  # |5 - 2| = 3 > max(1, 0.6)
    assert not res["cases"][0]["p50_pass"]


def test_crosscheck_ceiling_ratio():
    runs = _runs(2000, 2001, 0.6, 150)
    runs = pd.concat([runs, pd.DataFrame([{"experiment": "crosscheck_ceiling_perftest_single", "queue_type": "classic",
                                            "valid": True, "recv_rate_mean": 20000.0, "flags": ""}])])
    calib = {"max_clean_rate_per_producer": 6000, "per_step": {"6000": {"consumed_mean": [5990, 6000, 6001]}}}
    assert evaluate(runs, calib)["ceiling"]["ratio"] == 0.3


def test_fig_e2_renders_png_and_svg(tmp_path: Path):
    proc = tmp_path / "processed"
    proc.mkdir()
    rows = []
    for i, rate in enumerate([500, 1000, 2000, 4000]):
        for qt in ("classic", "quorum"):
            base = 1.0 if qt == "classic" else 2.0
            rows.append({"experiment": "e2_latency_vs_load_single", "config_id": f"{qt}{i}", "tool": "harness",
                         "fault_name": None, "queue_type": qt, "topology": "single", "series_label": f"{qt}-single",
                         "rate_total_target": rate, "offered_mean_median": rate, "n_valid": 3, "n_hollow": int(rate == 4000),
                         "p50_ms_median": base * (1 + i), "p95_ms_median": base * (2 + i), "p99_ms_median": base * (4 + 3 * i),
                         "p99_ms_min": base * (3 + 3 * i), "p99_ms_max": base * (6 + 3 * i)})
    pd.DataFrame(rows).to_csv(proc / "configs.csv", index=False)
    pd.DataFrame([{"experiment": "e2_latency_vs_load_single", "series_label": "classic-single", "peak_sustainable": 2000,
                   "first_failing_rate": 4000, "knee_found": True}]).to_csv(proc / "peak_sustainable.csv", index=False)
    out = tmp_path / "fig"
    rows = render_figures(only="fig_e2_latency_vs_load", processed=proc, out=out)
    assert rows[0]["status"] == "ok"
    assert (out / "fig_e2_latency_vs_load.png").stat().st_size > 10_000
    svg = (out / "fig_e2_latency_vs_load.svg").read_text()
    assert "not absolute performance" in svg
    assert "#0072B2".lower() in svg.lower() and "#D55E00".lower() in svg.lower()
    assert (out / "figures_index.csv").exists()
