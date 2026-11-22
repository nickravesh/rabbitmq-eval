"""PerfTest (pivotalrabbitmq/perf-test 2.26.0) runner and output parsers (§2.6, §7.3, PT1).

Written against real captures of the pinned image (tests/fixtures/perftest_2.26.0_sample.*).
PerfTest 2.26.0 offers ``-o/--output-file`` (per-second CSV); it is the preferred source.
The console parser handles the same per-second lines printed on stdout.
"""

from __future__ import annotations

import io
from pathlib import Path
import re
import tarfile
import time
from typing import Any

import pandas as pd

TIMESERIES_COLUMNS = [
    "t_s", "send_rate", "recv_rate", "lat_min_us", "lat_median_us", "lat_p75_us", "lat_p95_us", "lat_p99_us",
]
# Extra columns the pinned version prints (kept for diagnosis; not part of §6.1's list).
EXTRA_COLUMNS = ["confirm_rate", "nack_rate", "lat_max_us", "confirm_lat_median_us", "confirm_lat_p99_us"]

# id: X, time 1.000 s, sent: 2002 msg/s, confirmed: 2002 msg/s, nacked: 0 msg/s, received: 2002 msg/s,
#   min/median/75th/95th/99th/max consumer latency: 113/7519/9926/11404/12515/15255 µs,
#   confirm latency: 178/5672/8598/12464/14745/15369 µs
_NUM = r"(\d+(?:\.\d+)?)"
CONSOLE_ROW_RE = re.compile(
    rf"time:?\s*{_NUM}\s*s,\s*sent:\s*{_NUM}\s*msg/s"
    rf"(?:,\s*returned:\s*{_NUM}\s*msg/s)?"
    rf"(?:,\s*confirmed:\s*(?P<confirmed>{_NUM})\s*msg/s)?"
    rf"(?:,\s*nacked:\s*(?P<nacked>{_NUM})\s*msg/s)?"
    rf",\s*received:\s*(?P<received>{_NUM})\s*msg/s"
    rf"(?:,\s*min/median/75th/95th/99th(?:/max)?\s*consumer latency:\s*(?P<lat>[\d/]+)\s*(?:µs|us|ms))?"
    rf"(?:,\s*confirm latency:\s*(?P<clat>[\d/]+)\s*(?:µs|us|ms))?"
)
SUMMARY_RE = {
    "send_rate_avg": re.compile(rf"sending rate avg:\s*{_NUM}\s*msg/s"),
    "recv_rate_avg": re.compile(rf"receiving rate avg:\s*{_NUM}\s*msg/s"),
    "consumer_latency_us": re.compile(r"consumer latency min/median/75th/95th/99th(?:/max)?\s*([\d/]+)\s*(?:µs|us)"),
    "confirm_latency_us": re.compile(r"confirm latency min/median/75th/95th/99th(?:/max)?\s*([\d/]+)\s*(?:µs|us)"),
}
CSV_COLUMNS = {
    "time (s)": "t_s",
    "published (msg/s)": "send_rate",
    "received (msg/s)": "recv_rate",
    "confirmed (msg/s)": "confirm_rate",
    "nacked (msg/s)": "nack_rate",
    "min consumer latency (µs)": "lat_min_us",
    "median consumer latency (µs)": "lat_median_us",
    "75th p. consumer latency (µs)": "lat_p75_us",
    "95th p. consumer latency (µs)": "lat_p95_us",
    "99th p. consumer latency (µs)": "lat_p99_us",
    "median confirm latency (µs)": "confirm_lat_median_us",
    "99th p. confirm latency (µs)": "confirm_lat_p99_us",
}


def _empty() -> pd.DataFrame:
    return pd.DataFrame({c: pd.Series(dtype=float) for c in TIMESERIES_COLUMNS + EXTRA_COLUMNS})


def parse_perftest_output(text: str | Path) -> pd.DataFrame:
    """Per-second rows from PerfTest console output (one row per ``time … s`` line)."""
    content = Path(text).read_text(encoding="utf-8") if isinstance(text, Path) else str(text)
    rows = []
    for line in content.splitlines():
        m = CONSOLE_ROW_RE.search(line)
        if not m:
            continue
        g = m.groups()
        row: dict[str, Any] = {"t_s": float(g[0]), "send_rate": float(g[1]), "recv_rate": float(m["received"])}
        row["confirm_rate"] = float(m["confirmed"]) if m["confirmed"] else None
        row["nack_rate"] = float(m["nacked"]) if m["nacked"] else None
        if m["lat"]:
            v = [float(x) for x in m["lat"].split("/")]
            row.update(lat_min_us=v[0], lat_median_us=v[1], lat_p75_us=v[2], lat_p95_us=v[3], lat_p99_us=v[4])
            row["lat_max_us"] = v[5] if len(v) > 5 else None
        if m["clat"]:
            c = [float(x) for x in m["clat"].split("/")]
            row.update(confirm_lat_median_us=c[1], confirm_lat_p99_us=c[4])
        rows.append(row)
    if not rows:
        return _empty()
    return pd.DataFrame(rows).reindex(columns=TIMESERIES_COLUMNS + EXTRA_COLUMNS)


def parse_perftest_csv(text: str | Path) -> pd.DataFrame:
    """Per-second rows from the ``-o/--output-file`` CSV of PerfTest 2.26.0."""
    src = Path(text) if isinstance(text, Path) else io.StringIO(str(text))
    raw = pd.read_csv(src)
    df = raw.rename(columns=CSV_COLUMNS)
    df = df[[c for c in CSV_COLUMNS.values() if c in df.columns]]
    return df.reindex(columns=TIMESERIES_COLUMNS + EXTRA_COLUMNS).astype(float)


def parse_perftest_summary(text: str | Path) -> dict[str, Any]:
    """Final summary lines (rates and latency quantiles as printed by PerfTest)."""
    content = Path(text).read_text(encoding="utf-8") if isinstance(text, Path) else str(text)
    out: dict[str, Any] = {}
    for key, rx in SUMMARY_RE.items():
        m = rx.search(content)
        if not m:
            out[key] = None
        elif key.endswith("_us"):
            out[key] = [float(x) for x in m.group(1).split("/")]
        else:
            out[key] = float(m.group(1))
    return out


# ----------------------------------------------------------------------------- running


def build_perftest_args(cfg: Any, run_id: str, uri_node: str = "rabbit1", out_file: str = "/tmp/perftest.csv") -> list[str]:
    """PerfTest command line for a RunConfig with ``tool: perftest`` (flags verified with --help on 2.26.0)."""
    pt = cfg.perftest
    wl = cfg.workload
    args = [
        "--uri", f"amqp://bench:bench@{uri_node}",
        "-x", str(pt.producers),
        "-y", str(pt.consumers),
        "-s", str(wl.size_bytes),
        "-z", str(int(pt.time_s)),
        "-q", str(pt.prefetch),
        "-u", "bench.q.0",
        "-ad", "false",
        "--id", run_id,
        "-o", out_file,
    ]
    if wl.confirms:
        args += ["-c", str(pt.confirm_pending)]
    if wl.persistent:
        args += ["-f", "persistent"]
    if cfg.queue.type == "quorum":
        args += ["--quorum-queue"]
    else:
        args += ["-qa", "x-queue-type=classic"]
    if pt.ack == "auto":
        args += ["-a"]
    args += [str(a) for a in pt.extra_args]
    return args


def run_perftest(
    cfg: Any,
    run_dir: Path,
    run_id: str,
    docker_client: Any,
    env: Any,
    image: str,
    uri_node: str = "rabbit1",
) -> pd.DataFrame:
    """Run PerfTest in its own container on the compose network; write perftest_stdout.txt and
    perftest_timeseries.csv into ``run_dir`` and return the time series.

    The ``-o`` file is copied out of the stopped container with ``get_archive`` (no bind mount:
    the bench container does not know the host path of ``results/``).
    """
    out_file = "/tmp/perftest.csv"
    args = build_perftest_args(cfg, run_id, uri_node=uri_node, out_file=out_file)
    (run_dir / "perftest_args.txt").write_text(" ".join(args) + "\n", encoding="utf-8")
    name = f"perftest-{run_id}".replace("__", "-")[:120]
    try:
        docker_client.containers.get(name).remove(force=True)
    except Exception:
        pass
    container = docker_client.containers.run(
        image,
        command=args,
        name=name,
        network=getattr(env, "network", "rmqeval_default"),
        nano_cpus=int(float(getattr(env, "bench_cpus", 3.0)) * 1e9),
        mem_limit="2g",
        detach=True,
    )
    try:
        result = container.wait(timeout=float(cfg.perftest.time_s) + 120.0)
        stdout = container.logs(stdout=True, stderr=True).decode("utf-8", errors="replace")
        (run_dir / "perftest_stdout.txt").write_text(stdout, encoding="utf-8")
        if int(result.get("StatusCode", 1)) != 0:
            raise RuntimeError(f"perftest exited with {result.get('StatusCode')}; see perftest_stdout.txt")
        stream, _ = container.get_archive(out_file)
        buf = io.BytesIO(b"".join(stream))
        with tarfile.open(fileobj=buf) as tar:
            member = tar.getmembers()[0]
            csv_text = tar.extractfile(member).read().decode("utf-8")
        (run_dir / "perftest_timing_raw.csv").write_text(csv_text, encoding="utf-8")
    finally:
        try:
            container.remove(force=True)
        except Exception:
            pass
    ts = parse_perftest_csv(csv_text)
    if ts.empty:
        ts = parse_perftest_output(stdout)
    ts.to_csv(run_dir / "perftest_timeseries.csv", index=False)
    return ts


class PerfTestRunner:
    """Thin object wrapper used by the orchestrator."""

    def __init__(self, docker_client: Any, env: Any, image: str) -> None:
        self.docker_client = docker_client
        self.env = env
        self.image = image

    def run(self, cfg: Any, run_dir: Path, run_id: str, uri_node: str = "rabbit1") -> pd.DataFrame:
        t = time.monotonic()
        ts = run_perftest(cfg, run_dir, run_id, self.docker_client, self.env, self.image, uri_node=uri_node)
        if ts.empty:
            raise RuntimeError(f"perftest produced no time series after {time.monotonic() - t:.0f} s")
        return ts
