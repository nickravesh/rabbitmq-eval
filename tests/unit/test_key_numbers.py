"""key_numbers.json (§6.5): each number traceable to one table cell; ambiguity or absence gives null."""

from __future__ import annotations

from pathlib import Path

import pandas as pd

from rmqbench.key_numbers import compute_key_numbers, fmt, numbers_markdown


def _write(proc: Path) -> None:
    pd.DataFrame([
        {"experiment": "e1_peak_throughput_single", "queue_type": "classic", "persistent": True, "size_bytes": 1024,
         "topology": "single", "recv_rate_median": 38548.5, "mb_s_median": 39.5, "n_reps": 1},
        {"experiment": "e1_peak_throughput_single", "queue_type": "quorum", "persistent": True, "size_bytes": 1024,
         "topology": "single", "recv_rate_median": 20558.9, "mb_s_median": 21.1, "n_reps": 1},
        {"experiment": "e1_peak_throughput_cluster3", "queue_type": "quorum", "persistent": True, "size_bytes": 1024,
         "topology": "cluster3", "recv_rate_median": 8657.7, "mb_s_median": 8.9, "n_reps": 1},
    ]).to_csv(proc / "perftest.csv", index=False)
    pd.DataFrame([
        {"run_id": "a", "experiment": "e7_consumer_crash_single", "label": "classic-consumer-crash", "valid": True,
         "lost": 0, "duplicates": 0, "redelivered_rows": 100, "prefetch": 100, "fault_invisible": True},
        {"run_id": "b", "experiment": "e7_consumer_crash_single", "label": "quorum-consumer-crash", "valid": True,
         "lost": 0, "duplicates": 2, "redelivered_rows": 100, "prefetch": 100, "fault_invisible": True},
        {"run_id": "c", "experiment": "e7_consumer_crash_single", "label": "quorum-consumer-crash", "valid": False,
         "lost": None, "duplicates": 0, "redelivered_rows": 0, "prefetch": 100, "fault_invisible": True},
    ]).to_csv(proc / "runs.csv", index=False)


def test_cells_ratios_and_sources(tmp_path: Path):
    _write(tmp_path)
    n = compute_key_numbers(tmp_path)["numbers"]
    e = n["e1.single.classic_persistent_1024B.msg_s"]
    assert e["value"] == 38548 or e["value"] == 38549
    assert e["source"].startswith("perftest.csv[experiment=e1_peak_throughput_single") and e["n"] == 1
    assert abs(n["e1.classic_over_quorum_1KB"]["value"] - 38548.5 / 20558.9) < 0.01
    assert n["e1.cluster3_over_single_quorum_1KB_pct"]["value"] == 42
    assert n["e7.classic.redelivered_rows"]["value"] == 100
    # two rows match quorum-consumer-crash -> ambiguous -> null, never a guess
    assert n["e7.quorum.duplicates"]["value"] is None
    # absent table -> null
    assert n["e2.classic_single.peak_sustainable_msg_s"]["value"] is None
    assert n["all.runs"]["value"] == 3 and n["all.valid_runs"]["value"] == 2 and n["all.lost_total"]["value"] == 0


def test_fmt_and_markdown(tmp_path: Path):
    assert fmt({"value": 38548.0, "unit": "msg/s"}) == "38,548"
    assert fmt({"value": 0.346, "unit": "ms"}) == "0.35 ms"
    assert fmt({"value": 50569.0, "unit": "ms"}) == "50.6 s"
    assert fmt({"value": None, "unit": "s"}) == "n/a"
    assert fmt({"value": 1.87, "unit": "x"}) == "1.9×"
    _write(tmp_path)
    md = numbers_markdown(compute_key_numbers(tmp_path))
    assert md.startswith("<!-- GENERATED") and "`e1.classic_over_quorum_1KB` | 1.9×" in md


def test_render_template_fills_and_flags_unknown():
    from rmqbench.key_numbers import render_template

    payload = {"processed": "p", "generated_utc": "t",
               "numbers": {"a.b": {"value": 0.0, "unit": "messages"}, "c": {"value": 21.56, "unit": "s"}}}
    text, unknown = render_template("lost {{a.b}}, outage {{ c }}, x {{nope}}", payload)
    assert text == "lost 0, outage 21.6 s, x ??nope??" and unknown == ["nope"]


def test_deck_template_uses_only_known_keys():
    import json
    import re

    root = Path(__file__).resolve().parents[2]
    tmpl = root / "slides" / "deck.template.md"
    kn = root / "results" / "pilot" / "processed" / "key_numbers.json"
    if not (tmpl.exists() and kn.exists()):
        import pytest
        pytest.skip("deck template or key numbers not present")
    keys = set(json.loads(kn.read_text())["numbers"])
    used = set(re.findall(r"\{\{\s*([A-Za-z0-9_.\-]+)\s*\}\}", tmpl.read_text()))
    assert used and used <= keys, sorted(used - keys)
    # exactly 12 slides (§6.5): front matter + 11 separators
    body = tmpl.read_text().split("\n---\n", 1)[1]
    assert body.count("\n---\n") + 1 == 12
