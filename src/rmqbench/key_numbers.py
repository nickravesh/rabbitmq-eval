"""key_numbers.json (§6.5, §8 Phase 6): every number quoted on the slides, each with its source.

Each entry is ``{"value": ..., "unit": ..., "source": "<table>[<filter>].<column>", "n": <reps>}`` so a
number in the deck can be traced to one cell of one processed table. Missing data gives ``value: null``
(never a guess). `slides/numbers.md` is generated from this file (`rmqbench numbers-md`).
"""

from __future__ import annotations

import datetime as _dt
import json
import os
from pathlib import Path
from typing import Any

import pandas as pd

from rmqbench.plots.style import read_table


def _num(v: Any) -> float | None:
    if v is None:
        return None
    try:
        f = float(v)
    except (TypeError, ValueError):
        return None
    return None if pd.isna(f) else f


class _Collector:
    def __init__(self, processed: Path) -> None:
        self.processed = processed
        self.tables: dict[str, pd.DataFrame] = {}
        self.out: dict[str, dict[str, Any]] = {}

    def table(self, name: str) -> pd.DataFrame:
        if name not in self.tables:
            self.tables[name] = read_table(self.processed / name)
        return self.tables[name]

    def cell(self, key: str, table: str, where: dict[str, Any], column: str, unit: str,
             n_col: str | None = None, digits: int | None = None) -> float | None:
        """One cell; the filter must match exactly one row, else the value is null."""
        df = self.table(table)
        src = f"{table}[{', '.join(f'{k}={v}' for k, v in where.items())}].{column}"
        val, n = None, None
        if not df.empty and column in df.columns:
            m = df
            for k, v in where.items():
                if k not in m.columns:
                    m = m.iloc[0:0]
                    break
                col = m[k]
                if isinstance(v, bool):
                    m = m[col.map(lambda x: str(x).strip().lower() in ("true", "1", "1.0")) == v]
                else:
                    m = m[col.astype(str) == str(v)]
            if len(m) == 1:
                val = _num(m[column].iloc[0])
                if n_col and n_col in m.columns:
                    n = _num(m[n_col].iloc[0])
        if val is not None and digits is not None:
            val = round(val, digits)
        self.out[key] = {"value": val, "unit": unit, "source": src, "n": None if n is None else int(n)}
        return val

    def derived(self, key: str, value: float | None, unit: str, formula: str, digits: int = 2) -> None:
        self.out[key] = {"value": None if value is None else round(value, digits), "unit": unit,
                         "source": f"derived: {formula}", "n": None}


def _ratio(a: float | None, b: float | None) -> float | None:
    return None if a is None or b in (None, 0) else a / b


def compute_key_numbers(processed: Path, reference: Path | None = None,
                        calibration: Path | None = None) -> dict[str, Any]:
    """``processed``: tables of the results of record (results/pilot/processed under DEV-012).
    ``reference``: tables holding the validation runs (cross-check; results/processed)."""
    c = _Collector(processed)
    E1S, E1C = "e1_peak_throughput_single", "e1_peak_throughput_cluster3"
    pt = "perftest.csv"
    # E1 peak throughput (PerfTest, msg/s)
    for qt, pers in (("classic", True), ("classic", False), ("quorum", True)):
        for size in (128, 1024, 16384, 131072):
            tag = f"{qt}_{'persistent' if pers else 'transient'}_{size}B"
            c.cell(f"e1.single.{tag}.msg_s", pt, {"experiment": E1S, "queue_type": qt, "persistent": pers,
                                                     "size_bytes": size}, "recv_rate_median", "msg/s", "n_reps", 0)
    for size in (128, 1024, 16384, 131072):
        c.cell(f"e1.cluster3.quorum_persistent_{size}B.msg_s", pt,
               {"experiment": E1C, "queue_type": "quorum", "size_bytes": size}, "recv_rate_median", "msg/s", "n_reps", 0)
    o = c.out
    c.derived("e1.classic_over_quorum_1KB", _ratio(o["e1.single.classic_persistent_1024B.msg_s"]["value"],
                                                   o["e1.single.quorum_persistent_1024B.msg_s"]["value"]),
              "x", "e1.single.classic_persistent_1024B / e1.single.quorum_persistent_1024B")
    c.derived("e1.cluster3_over_single_quorum_1KB_pct",
              None if (r := _ratio(o["e1.cluster3.quorum_persistent_1024B.msg_s"]["value"],
                                   o["e1.single.quorum_persistent_1024B.msg_s"]["value"])) is None else 100 * r,
              "%", "100 * e1.cluster3.quorum_persistent_1024B / e1.single.quorum_persistent_1024B", 0)
    c.cell("e1.single.classic_persistent_128KB.mb_s", pt, {"experiment": E1S, "queue_type": "classic",
           "persistent": True, "size_bytes": 131072}, "mb_s_median", "MB/s", "n_reps", 0)

    # E2 latency vs load (harness)
    ps = "peak_sustainable.csv"
    for exp, series, key in (("e2_latency_vs_load_single", "classic-single-1024B-3p3c", "classic_single"),
                             ("e2_latency_vs_load_single", "quorum-single-1024B-3p3c", "quorum_single"),
                             ("e2_latency_vs_load_cluster3", "quorum-cluster3-1024B-3p3c", "quorum_cluster3")):
        w = {"experiment": exp, "series_label": series}
        c.cell(f"e2.{key}.peak_sustainable_msg_s", ps, w, "peak_sustainable", "msg/s", None, 0)
        c.cell(f"e2.{key}.first_failing_msg_s", ps, w, "first_failing_rate", "msg/s", None, 0)
        c.cell(f"e2.{key}.knee_found", ps, w, "knee_found", "bool")
        o[f"e2.{key}.knee_found"]["value"] = (None if o[f"e2.{key}.knee_found"]["value"] is None
                                              else bool(o[f"e2.{key}.knee_found"]["value"]))
    cf = "configs.csv"
    for exp, qt, topo in (("e2_latency_vs_load_single", "classic", "single"),
                          ("e2_latency_vs_load_single", "quorum", "single"),
                          ("e2_latency_vs_load_cluster3", "quorum", "cluster3")):
        for rate in (1000, 2000, 8000):
            for p in ("p50", "p99"):
                c.cell(f"e2.{qt}_{topo}.{rate}.{p}_ms", cf, {"experiment": exp, "queue_type": qt,
                       "rate_total_target": float(rate)}, f"{p}_ms_median", "ms", "n_valid", 2)

    # E3 bursts, overload, disk alarm (runs.csv, one rep each under DEV-012)
    rn = "runs.csv"
    for qt in ("classic", "quorum"):
        c.cell(f"e3.burst.{qt}.p99_ms", rn, {"experiment": "e3_burst_overload_single", "label": f"burst-{qt}"},
               "p99_ms", "ms", None, 1)
        c.cell(f"e3.overload.{qt}.consumed_msg_s", rn, {"experiment": "e3_burst_overload_single",
               "label": f"overload-{qt}"}, "consumed_mean", "msg/s", None, 0)
        c.cell(f"e3.overload.{qt}.p99_s", rn, {"experiment": "e3_burst_overload_single", "label": f"overload-{qt}"},
               "p99_ms", "ms", None, 0)
        c.cell(f"e3.disk_alarm.{qt}.outage_s", rn, {"experiment": "e3_disk_alarm_single",
               "label": f"{qt}-disk-alarm"}, "outage_s", "s", None, 1)
        c.cell(f"e3.disk_alarm.{qt}.lost", rn, {"experiment": "e3_disk_alarm_single", "label": f"{qt}-disk-alarm"},
               "lost", "messages", None, 0)
        c.cell(f"e3.disk_alarm.{qt}.unknown", rn, {"experiment": "e3_disk_alarm_single",
               "label": f"{qt}-disk-alarm"}, "unknown", "messages", None, 0)

    # Faults: E5 broker crash, E6 cluster, E7 consumer crash (runs.csv / recovery.csv)
    e5 = "e5_broker_crash_single"
    for qt, pers, conf in (("classic", True, True), ("classic", True, False), ("classic", False, True),
                           ("classic", False, False), ("quorum", True, True), ("quorum", True, False)):
        lab = f"{qt}-persistent_{pers}-confirms_{conf}"
        tag = f"{qt}_{'persistent' if pers else 'transient'}_{'confirms' if conf else 'noconfirms'}"
        # confirms on: outage (R1) and `lost`; confirms off: undelivered (`lost_unconfirmed_mode`, DEV-014)
        cols = ((("outage_s", "s", 1), ("lost", "messages", 0)) if conf
                else (("lost_unconfirmed_mode", "messages", 0),))
        for col, unit, d in (*cols, ("client_reconnect_s", "s", 1), ("unknown", "messages", 0),
                             ("duplicates", "messages", 0), ("t_recovered_s", "s", 1)):
            c.cell(f"e5.{tag}.{col}", rn, {"experiment": e5, "label": lab}, col, unit, None, d)
    for exp, lab, tag in (("e6_leader_kill_cluster3", "quorum-kill-home-node", "leader_kill.quorum"),
                          ("e6_leader_kill_cluster3", "classic-kill-home-node", "leader_kill.classic"),
                          ("e6_quorum_loss_cluster3", "quorum-quorum-loss", "quorum_loss.quorum")):
        for col, unit, d in (("outage_s", "s", 1), ("outage_start_s", "s", 1), ("t_publish_resumed_s", "s", 1),
                             ("t_consume_resumed_s", "s", 1), ("t_recovered_s", "s", 1), ("t_drained_s", "s", 1),
                             ("lost", "messages", 0), ("unknown", "messages", 0), ("duplicates", "messages", 0),
                             ("fault_invisible", "bool", None)):
            c.cell(f"e6.{tag}.{col}", rn, {"experiment": exp, "label": lab}, col, unit, None, d)
    for qt in ("classic", "quorum"):
        for col, unit in (("lost", "messages"), ("duplicates", "messages"), ("redelivered_rows", "messages"),
                          ("prefetch", "messages"), ("fault_invisible", "bool")):
            c.cell(f"e7.{qt}.{col}", rn, {"experiment": "e7_consumer_crash_single", "label": f"{qt}-consumer-crash"},
                   col, unit, None, 0 if unit == "messages" else None)

    # Totals over the results of record
    runs = c.table(rn)
    if not runs.empty:
        v = runs["valid"].map(lambda x: str(x).strip().lower() in ("true", "1", "1.0"))
        c.out["all.runs"] = {"value": int(len(runs)), "unit": "runs", "source": "runs.csv: row count", "n": None}
        c.out["all.valid_runs"] = {"value": int(v.sum()), "unit": "runs", "source": "runs.csv: valid == True",
                                   "n": None}
        lost = pd.to_numeric(runs.loc[v, "lost"], errors="coerce")
        c.out["all.lost_total"] = {"value": int(lost.fillna(0).sum()), "unit": "messages",
                                   "source": "runs.csv: sum(lost) over valid runs (null lost excluded)", "n": None}
        c.out["all.experiments"] = {"value": int(runs["experiment"].nunique()), "unit": "experiments",
                                    "source": "runs.csv: distinct experiment", "n": None}

    # Validation: PerfTest cross-check and calibration (§7.3, §7.5) from the reference tables
    if reference is not None:
        from rmqbench.crosscheck import evaluate

        ref_runs = read_table(reference / "runs.csv")
        calib = json.loads(calibration.read_text()) if calibration and calibration.exists() else None
        if not ref_runs.empty:
            res = evaluate(ref_runs, calib)
            for case in res["cases"]:
                k = f"crosscheck.{case['case']}_{case['queue_type']}"
                for col, unit in (("harness_consumed_mean", "msg/s"), ("perftest_recv_rate", "msg/s"),
                                  ("harness_p50_ms", "ms"), ("perftest_p50_ms", "ms")):
                    c.out[f"{k}.{col}"] = {"value": _num(case.get(col)), "unit": unit,
                                           "source": f"crosscheck.evaluate({reference}/runs.csv).{case['case']}.{col}",
                                           "n": None}
                c.out[f"{k}.pass"] = {"value": bool(case["pass"]), "unit": "bool",
                                      "source": f"crosscheck.evaluate({reference}/runs.csv).{case['case']}.pass",
                                      "n": None}
            ratio = res["ceiling"].get("ratio")
            c.out["crosscheck.harness_ceiling_ratio"] = {"value": None if ratio is None else round(ratio, 2),
                                                         "unit": "ratio", "source": "crosscheck.evaluate: ceiling.ratio",
                                                         "n": None}
        if calib:
            c.out["calibration.max_clean_rate_per_producer"] = {
                "value": _num(calib.get("max_clean_rate_per_producer")), "unit": "msg/s",
                "source": "calibration.json: max_clean_rate_per_producer", "n": None}

    return {
        "generated_utc": _dt.datetime.now(_dt.UTC).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "git_commit": os.getenv("RMQ_GIT_COMMIT") or None,
        "processed": str(processed),
        "reference": None if reference is None else str(reference),
        "numbers": c.out,
    }


def write_key_numbers(processed: Path, out: Path | None = None, reference: Path | None = None,
                      calibration: Path | None = None) -> dict[str, Any]:
    payload = compute_key_numbers(processed, reference, calibration)
    out = out or processed / "key_numbers.json"
    out.write_text(json.dumps(payload, indent=2, sort_keys=False) + "\n", encoding="utf-8")
    return payload


def fmt(entry: dict[str, Any]) -> str:
    """Human formatting used by numbers.md and the slides."""
    v, unit = entry.get("value"), entry.get("unit")
    if v is None:
        return "n/a"
    if isinstance(v, bool) or unit == "bool":
        return "yes" if v else "no"
    if unit in ("msg/s", "messages", "runs", "MB/s", "experiments"):
        return f"{v:,.0f}"
    if unit == "%":
        return f"{v:.0f}%"
    if unit == "x":
        return f"{v:.1f}×"
    if unit == "ratio":
        return f"{v:.2f}"
    if unit == "s":
        return f"{v:.1f} s"
    if unit == "ms":
        if v < 10:
            return f"{v:.2f} ms"
        return f"{v:,.0f} ms" if v < 1000 else f"{v / 1000:,.1f} s"
    return str(v)


def numbers_markdown(payload: dict[str, Any]) -> str:
    """slides/numbers.md: generated table of every key number (never edited by hand)."""
    lines = ["<!-- GENERATED by `rmqbench numbers-md` from key_numbers.json - do not edit -->", "",
             "# Key numbers", "",
             f"Source tables: `{payload['processed']}` (results of record, DEV-012); validation: "
             f"`{payload.get('reference')}`. Generated {payload['generated_utc']} at commit "
             f"`{(payload.get('git_commit') or 'unknown')[:7]}`.", "",
             "| key | value | n | source |", "|---|---|---|---|"]
    for k, e in payload["numbers"].items():
        lines.append(f"| `{k}` | {fmt(e)} | {'' if e.get('n') is None else e['n']} | `{e['source']}` |")
    return "\n".join(lines) + "\n"


_PLACEHOLDER = __import__("re").compile(r"\{\{\s*([A-Za-z0-9_.\-]+)\s*\}\}")


def render_template(template: str, payload: dict[str, Any]) -> tuple[str, list[str]]:
    """Fill every ``{{key}}`` with the formatted key number. Returns (text, unknown keys); an unknown key is
    left visible as ``??key??`` so it can never pass silently."""
    nums = payload["numbers"]
    unknown: list[str] = []

    def sub(m: Any) -> str:
        k = m.group(1)
        if k not in nums:
            unknown.append(k)
            return f"??{k}??"
        return fmt(nums[k])

    text = _PLACEHOLDER.sub(sub, template)
    text = text.replace(
        "<!-- TEMPLATE: `rmqbench render-deck` fills every double-brace placeholder from key_numbers.json and writes deck.md. "
        "Edit this file, never deck.md. -->",
        f"<!-- GENERATED from slides/deck.template.md and {payload['processed']}/key_numbers.json "
        f"({payload['generated_utc']}); edit the template, then `make slides`. -->")
    return text, unknown
