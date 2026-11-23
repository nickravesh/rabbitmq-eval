"""Live demo dashboard (§6.7): `rmqbench demo <spec>` and `rmqbench demo-replay <run dir>`.

The dashboard only reads the files a run writes anyway (worker_stats-*.csv, events-*.jsonl, node_samples.csv,
queue_samples.csv), so it adds no load to the brokers. One reader, `read_state(run_dir, now_ns)`, serves both
the live run and the replay: the replay moves `now_ns` through the recorded run at 1x speed.
"""

from __future__ import annotations

import datetime as _dt
import hashlib
import json
import os
import sys
import threading
import time
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import pandas as pd
from rich.console import Group
from rich.live import Live
from rich.panel import Panel
from rich.table import Table
from rich.text import Text

NS = 1_000_000_000
SPARK = "▁▂▃▄▅▆▇█"
PHASES = [("run_start", "resetting brokers"), ("env_reset_done", "starting clients"), ("t_start", "warm-up"),
          ("warmup_end", "steady traffic"), ("t_fault", "FAULT"), ("producers_stop", "draining"),
          ("drain_done", "finishing"), ("run_end", "done")]


# --------------------------------------------------------------------------------------------- state
@dataclass
class State:
    phase: str = "waiting for the run"
    t_start_ns: int | None = None
    t_fault_ns: int | None = None
    elapsed_s: float = 0.0
    since_fault_s: float | None = None
    published: list[float] = field(default_factory=list)   # msg/s per second (confirmed)
    consumed: list[float] = field(default_factory=list)    # msg/s per second (delivered)
    p50_ms: float | None = None
    p99_ms: float | None = None
    counters: dict[str, float] = field(default_factory=dict)
    nodes: list[tuple[str, bool, str]] = field(default_factory=list)  # (node, up, role)
    outage_start_s: float | None = None   # relative to the fault
    outage_s: float | None = None          # running or final
    outage_open: bool = False
    fault_steps: list[str] = field(default_factory=list)
    done: bool = False


def _events(run_dir: Path) -> pd.DataFrame:
    rows = []
    for f in sorted(run_dir.glob("events-*.jsonl")):
        for line in f.read_text(encoding="utf-8").splitlines():
            if line.strip():
                try:
                    rows.append(json.loads(line))
                except json.JSONDecodeError:
                    pass  # a line being written right now
    return pd.DataFrame(rows, columns=["t_ns", "src", "event", "data"])


def _csv(path: Path) -> pd.DataFrame:
    if not path.exists() or path.stat().st_size == 0:
        return pd.DataFrame()
    try:
        return pd.read_csv(path)
    except Exception:  # noqa: BLE001  (partially written line)
        return pd.DataFrame()


def _cum_to_delta(g: pd.DataFrame, col: str) -> pd.Series:
    """Cumulative counter -> per-row increments; a restart (counter goes down) starts from 0 again."""
    v = pd.to_numeric(g[col], errors="coerce").fillna(0.0)
    d = v.diff()
    d.iloc[0] = v.iloc[0]
    return d.where(d >= 0, v)


def read_state(run_dir: Path, now_ns: int | None = None, window_s: int = 60) -> State:
    """Dashboard state from the files of one run, using only records with t_ns <= now_ns."""
    st = State()
    ev = _events(run_dir)
    if now_ns is None:
        now_ns = time.monotonic_ns()
    if not ev.empty and (ev["event"] == "run_end").any():
        now_ns = min(now_ns, int(ev["t_ns"].max()))  # a finished run: never scan past its end
        ev = ev[ev["t_ns"] <= now_ns]
    orch = ev[ev["src"] == "orchestrator"] if not ev.empty else ev
    for name, label in PHASES:
        if not orch.empty and (orch["event"] == name).any():
            st.phase = label
    if not orch.empty and (orch["event"] == "run_end").any():
        st.done = True
    t_start = orch[orch["event"] == "t_start"]["t_ns"] if not orch.empty else pd.Series(dtype="int64")
    t_fault = orch[orch["event"] == "t_fault"]["t_ns"] if not orch.empty else pd.Series(dtype="int64")
    st.t_start_ns = int(t_start.iloc[0]) if len(t_start) else None
    st.t_fault_ns = int(t_fault.iloc[0]) if len(t_fault) else None
    if st.t_start_ns is not None:
        st.elapsed_s = max(0.0, (now_ns - st.t_start_ns) / NS)
    if st.t_fault_ns is not None:
        st.since_fault_s = (now_ns - st.t_fault_ns) / NS
    if not orch.empty:
        for d in orch[orch["event"] == "fault_step"]["data"]:
            st.fault_steps.append(f"{d.get('action')} {d.get('target')}")

    # workers: per-second rates and counters
    w = pd.concat([_csv(f) for f in sorted(run_dir.glob("worker_stats-*.csv"))] or [pd.DataFrame()],
                  ignore_index=True)
    if not w.empty and "t_ns" in w.columns:
        w = w[w["t_ns"] <= now_ns].copy()
    sec_pub: dict[int, float] = {}
    sec_con: dict[int, float] = {}
    if not w.empty and st.t_start_ns is not None:
        # a stats row is written at the end of its 1-s interval: it belongs to the second that just ended
        w["sec"] = ((w["t_ns"] - st.t_start_ns) // NS - 1).astype(int)
        prod = w[w["role"] == "producer"]
        cons = w[w["role"] == "consumer"]
        for _, g in prod.groupby("worker_id"):
            g = g.sort_values("t_ns")
            for s, d in zip(g["sec"], _cum_to_delta(g, "acked")):
                sec_pub[s] = sec_pub.get(s, 0.0) + d
            last = g.iloc[-1]
            for c in ("sent", "acked", "nacked", "unknown"):
                st.counters[c] = st.counters.get(c, 0.0) + float(pd.to_numeric(last.get(c), errors="coerce") or 0)
        for _, g in cons.groupby("worker_id"):
            g = g.sort_values("t_ns")
            dd = _cum_to_delta(g, "delivered")
            for s, d in zip(g["sec"], dd):
                sec_con[s] = sec_con.get(s, 0.0) + d
            st.counters["delivered"] = st.counters.get("delivered", 0.0) + float(dd.sum())
            if "redelivered" in g.columns:
                st.counters["redelivered"] = (st.counters.get("redelivered", 0.0)
                                              + float(_cum_to_delta(g, "redelivered").sum()))
        last_cons = int(cons["t_ns"].max()) if len(cons) else now_ns
        recent = cons[cons["t_ns"] >= min(now_ns, last_cons) - 5 * NS]
        if "lat_p50_ms" in recent.columns:
            p50 = pd.to_numeric(recent["lat_p50_ms"], errors="coerce").dropna()
            p99 = pd.to_numeric(recent["lat_p99_ms"], errors="coerce").dropna()
            st.p50_ms = float(p50.median()) if len(p50) else None
            st.p99_ms = float(p99.max()) if len(p99) else None
        last_sec = int((now_ns - st.t_start_ns) // NS)
        secs = range(max(0, last_sec - window_s), last_sec)
        st.published = [sec_pub.get(s, 0.0) for s in secs]
        st.consumed = [sec_con.get(s, 0.0) for s in secs]

    # outage timer: starts at a lost connection or the first second without confirms after the fault,
    # stops at the first later second with confirms again
    if st.t_fault_ns is not None and st.t_start_ns is not None:
        f_sec = int((st.t_fault_ns - st.t_start_ns) // NS)
        last_sec = int((now_ns - st.t_start_ns) // NS)
        starts = []
        if not ev.empty:
            lost = ev[(ev["event"] == "connection_lost") & (ev["t_ns"] >= st.t_fault_ns)]
            if len(lost):
                starts.append((int(lost["t_ns"].min()) - st.t_fault_ns) / NS)
        stop_sec = None
        if not orch.empty and (orch["event"] == "producers_stop").any():
            stop_sec = int((int(orch[orch["event"] == "producers_stop"]["t_ns"].iloc[0]) - st.t_start_ns) // NS)
        # the last second before producers_stop is partial (workers write their rows unaligned): never an outage
        zero = [s for s in range(f_sec, last_sec)
                if sec_pub.get(s, 0.0) == 0 and (stop_sec is None or s < stop_sec - 1)]
        if zero:
            starts.append(float(zero[0] - f_sec))
        if starts:
            st.outage_start_s = max(0.0, min(starts))
            start_sec = f_sec + int(st.outage_start_s)
            resumed = [s for s in range(start_sec + 1, last_sec) if sec_pub.get(s, 0.0) > 0]
            if resumed:
                st.outage_s = float(resumed[0] - f_sec) - st.outage_start_s
                st.outage_open = False
            else:
                st.outage_s = (st.since_fault_s or 0.0) - st.outage_start_s
                st.outage_open = not st.done

    # nodes (sampler) and the queue leader
    ns = _csv(run_dir / "node_samples.csv")
    qs = _csv(run_dir / "queue_samples.csv")
    leader = None
    if not qs.empty:
        qs = qs[(qs["t_ns"] <= now_ns) & qs["ok"].astype(str).str.lower().eq("true")]
        if len(qs):
            leader = str(qs.iloc[-1]["leader_or_node"])
    qtype = _queue_type(run_dir)
    lead_word = "leader" if qtype == "quorum" else "queue home"
    if not ns.empty:
        ns = ns[ns["t_ns"] <= now_ns]
        for node, g in ns.groupby("node", sort=True):
            last = g.iloc[-1]
            up = str(last.get("ok")).lower() == "true" and str(last.get("running")).lower() == "true"
            if node == leader:
                role = lead_word if up else f"(was {lead_word})"
            else:
                role = "follower" if (up and qtype == "quorum") else ""
            st.nodes.append((str(node), up, role))
    return st


def _queue_type(run_dir: Path) -> str:
    try:
        meta = json.loads((run_dir / "meta.json").read_text())
    except Exception:  # noqa: BLE001
        return "quorum"
    cfg = meta.get("config") or {}
    return str((cfg.get("queue") or {}).get("type") or meta.get("queue_type") or "quorum")


# --------------------------------------------------------------------------------------------- rendering
def sparkline(values: list[float], top: float) -> str:
    if not values:
        return ""
    top = top or 1.0
    return "".join("·" if v <= 0 else SPARK[min(len(SPARK) - 1, int(round(v / top * (len(SPARK) - 1))))]
                   for v in values)


def render(st: State, title: str, summary: dict[str, Any] | None = None, hint: str = "") -> Group:
    head = Text()
    head.append(f"{title}\n", style="bold")
    head.append(f"phase: {st.phase}", style="bold red" if st.phase == "FAULT" else "bold green")
    head.append(f"   elapsed {st.elapsed_s:5.1f} s")
    if st.since_fault_s is not None:
        head.append(f"   since fault {st.since_fault_s:5.1f} s", style="red")
    if hint:
        head.append(f"\n{hint}", style="bold yellow")

    nodes = Table(title="nodes", expand=True, show_edge=False)
    nodes.add_column("node")
    nodes.add_column("state")
    nodes.add_column("role")
    for node, up, role in st.nodes:
        nodes.add_row(node, Text("up", style="green") if up else Text("DOWN", style="bold white on red"), role)

    top = max([*st.published, *st.consumed, 1.0])
    rates = Text()
    pub_now = st.published[-1] if st.published else 0.0
    con_now = st.consumed[-1] if st.consumed else 0.0
    rates.append(f"published {pub_now:7.0f} msg/s  ", style="bold #0072B2")
    rates.append(sparkline(st.published, top) + "\n", style="#0072B2")
    rates.append(f"consumed  {con_now:7.0f} msg/s  ", style="bold #E69F00")
    rates.append(sparkline(st.consumed, top), style="#E69F00")
    lat = Text(f"latency (last 5 s): p50 {_ms(st.p50_ms)}   p99 {_ms(st.p99_ms)}")

    cnt = Table(show_header=True, expand=True, show_edge=False)
    keys = ["sent", "acked", "nacked", "unknown", "delivered", "redelivered"]
    for k in keys:
        cnt.add_column(k, justify="right")
    counts = dict(st.counters)
    if summary:  # final counts from the run's message logs (§5.3); the live counters lag up to 1 s
        counts.update({k: summary[s] for k, s in (("sent", "sent"), ("acked", "acked"), ("nacked", "nacked"),
                                                   ("unknown", "unknown"), ("delivered", "delivered_distinct"),
                                                   ("redelivered", "redelivered_rows"))
                       if summary.get(s) is not None})
    cnt.add_row(*[f"{counts.get(k, 0):,.0f}" for k in keys])

    out = Text()
    if st.outage_s is not None:
        style = "bold white on red" if st.outage_open else "bold"
        out.append(f" outage {st.outage_s:5.1f} s {'(running)' if st.outage_open else ''} ", style=style)
        out.append(f"  started {st.outage_start_s:.1f} s after the fault")
    elif st.t_fault_ns is not None:
        out.append(" no outage seen by publishers " + ("" if st.done else "so far "), style="bold green")

    parts: list[Any] = [Panel(head), Panel(nodes), Panel(Group(rates, lat), title="last 60 s"),
                        Panel(cnt, title="messages"), out]
    if summary:
        parts.append(Panel(_summary_table(summary), title="result (§5 metrics of this run)", border_style="green"))
    return Group(*parts)


def _ms(v: float | None) -> str:
    return "  n/a " if v is None else (f"{v:6.1f} ms" if v < 1000 else f"{v / 1000:6.2f} s")


SUMMARY_KEYS = [("outage_s", "s"), ("t_consume_resumed_s", "s"), ("t_recovered_s", "s"), ("t_drained_s", "s"),
                ("lost", ""), ("duplicates", ""), ("unknown", ""), ("delivery_ratio", "")]


def _summary_table(summary: dict[str, Any]) -> Table:
    t = Table(show_header=False, expand=True, show_edge=False)
    t.add_column("metric")
    t.add_column("value", justify="right")
    for k, unit in SUMMARY_KEYS:
        v = summary.get(k)
        if v is None or (isinstance(v, float) and pd.isna(v)):
            txt = "n/a"
        elif unit == "s":
            txt = f"{float(v):.1f} s"
        elif k == "delivery_ratio":
            txt = f"{float(v):.4f}"
        else:
            txt = f"{float(v):,.0f}"
        t.add_row(k, txt)
    return t


def run_summary(run_dir: Path) -> dict[str, Any]:
    """§5 metrics of the finished run (same code as `rmqbench analyze`)."""
    from rmqbench.metrics.load import load_run
    from rmqbench.metrics.recovery import compute_recovery
    from rmqbench.metrics.reliability import account

    run = load_run(run_dir)
    acc = account(run)
    rec = compute_recovery(run) or {}
    out = {k: rec.get(k) for k, _ in SUMMARY_KEYS if k in rec}
    for k in ("lost", "duplicates", "unknown", "delivery_ratio", "sent", "acked", "nacked", "delivered_distinct",
              "redelivered_rows"):
        out[k] = acc.get(k)
    return out


# --------------------------------------------------------------------------------------------- live
def _stdin_trigger(trigger: threading.Event) -> None:
    try:
        sys.stdin.readline()
    except Exception:  # noqa: BLE001
        return
    trigger.set()


def run_live(spec_path: str, out_root: Path = Path("results/demo"), auto: bool = False) -> Path:
    from rmqbench.env import load_runtime_env
    from rmqbench.orchestrator import RunOrchestrator
    from rmqbench.plan import build_plan
    from rmqbench.spec import load_spec, validate_spec

    env = load_runtime_env()
    spec = load_spec(spec_path)
    errs = validate_spec(spec, env)
    if errs:
        raise ValueError("invalid demo spec:\n  - " + "\n  - ".join(errs))
    item = build_plan(spec, env=env, reps=1)[0]
    item.spec_path = str(spec_path)  # type: ignore[attr-defined]
    item.spec_sha256 = hashlib.sha256(Path(spec_path).read_bytes()).hexdigest()  # type: ignore[attr-defined]
    item.plan_seed = spec.seed  # type: ignore[attr-defined]
    stamp = _dt.datetime.now(_dt.UTC).strftime("%Y%m%dT%H%M%SZ")
    root = out_root / stamp
    orch = RunOrchestrator(env=env, results_dir=root, cooldown_s=0)
    trigger = threading.Event()
    orch.fault_trigger = trigger
    run_dir = root / item.experiment / item.config.config_id / f"rep{item.rep}"
    result: list[Any] = []
    worker = threading.Thread(target=lambda: result.append(orch.run_one(item)), daemon=True)
    interactive = sys.stdin.isatty() and not auto
    pre = spec.phases.pre_fault_s or 0
    if interactive:
        threading.Thread(target=_stdin_trigger, args=(trigger,), daemon=True).start()
    else:
        trigger.set()  # fires at the scheduled instant (pre_fault_s after the warm-up)
    title = f"{item.run_id} · {spec.queue.type} · {spec.topology}"
    worker.start()
    with Live(render(read_state(run_dir), title), refresh_per_second=4, screen=False) as live:
        while worker.is_alive():
            st = read_state(run_dir)
            hint = ""
            if spec.fault and st.t_fault_ns is None and st.phase == "steady traffic":
                hint = ("press ENTER to kill the queue leader" if interactive
                        else f"fault fires {pre:.0f} s after the warm-up")
            live.update(render(st, title, hint=hint))
            time.sleep(0.25)
        st = read_state(run_dir)
        summary = run_summary(run_dir) if (run_dir / "run_complete.json").exists() else {}
        (run_dir / "demo_summary.json").write_text(json.dumps(summary, indent=2, default=float), encoding="utf-8")
        live.update(render(st, title, summary=summary))
    latest = out_root / "latest"
    if latest.is_symlink() or latest.exists():
        latest.unlink()
    latest.symlink_to(os.path.relpath(run_dir, out_root))
    res = result[0] if result else None
    print(f"run dir: {run_dir}  status: {getattr(res, 'status', 'unknown')}  -> {latest}")
    return run_dir


# --------------------------------------------------------------------------------------------- replay
def run_replay(run_dir: Path, speed: float = 1.0, pause_at_fault: bool | None = None) -> None:
    """Re-render the dashboard of a recorded run at `speed`x. With a terminal, the replay waits for ENTER
    at the recorded fault instant (the same cue as the live demo)."""
    run_dir = Path(run_dir).resolve()
    ev = _events(run_dir)
    if ev.empty:
        raise FileNotFoundError(f"no events in {run_dir}")
    orch = ev[ev["src"] == "orchestrator"]
    t0 = int(orch[orch["event"] == "t_start"]["t_ns"].iloc[0]) - 2 * NS
    t_end = int(orch["t_ns"].max())
    tf = orch[orch["event"] == "t_fault"]["t_ns"]
    t_fault = int(tf.iloc[0]) if len(tf) else None
    if pause_at_fault is None:
        pause_at_fault = sys.stdin.isatty()
    summary_file = run_dir / "demo_summary.json"
    summary = json.loads(summary_file.read_text()) if summary_file.exists() else run_summary(run_dir)
    meta = json.loads((run_dir / "meta.json").read_text()) if (run_dir / "meta.json").exists() else {}
    title = f"REPLAY {meta.get('run_id', run_dir.name)}"
    wall0 = time.monotonic()
    paused_total = 0.0
    with Live(render(read_state(run_dir, t0), title), refresh_per_second=4) as live:
        cursor = t0
        while cursor < t_end:
            cursor = t0 + int(((time.monotonic() - wall0 - paused_total) * speed) * NS)
            if pause_at_fault and t_fault is not None and cursor >= t_fault - NS // 4 and paused_total == 0.0:
                live.update(render(read_state(run_dir, t_fault - 1), title,
                                   hint="press ENTER to kill the queue leader (replay)"))
                p0 = time.monotonic()
                sys.stdin.readline()
                paused_total = time.monotonic() - p0 + 1e-9
                continue
            live.update(render(read_state(run_dir, min(cursor, t_end)), title))
            time.sleep(0.25)
        live.update(render(read_state(run_dir, t_end), title, summary=summary))
