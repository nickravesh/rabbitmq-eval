"""PerfTest comparator subprocess runner and output parser (PT1)."""

from __future__ import annotations

from pathlib import Path
import re
from typing import Any
import pandas as pd

# Regex matching per-second output line:
# id: rmqeval-crosscheck, time: 1.000s, sent: 1998 msg/s, confirmed: 1998 msg/s, received: 1990 msg/s, min/median/75th/95th/99th latency: 310/535/710/1240/2310 us
PERFTEST_ROW_RE = re.compile(
    r"time:\s*(?P<t_s>[\d\.]+)s,\s*"
    r"sent:\s*(?P<send_rate>[\d\.]+)\s*msg/s,\s*"
    r"(?:confirmed:\s*[\d\.]+\s*msg/s,\s*)?"
    r"received:\s*(?P<recv_rate>[\d\.]+)\s*msg/s,\s*"
    r"(?:min/median/75th/95th/99th\s+latency|latency):\s*"
    r"(?P<lat_min_us>[\d\.]+)/(?P<lat_median_us>[\d\.]+)/(?P<lat_p75_us>[\d\.]+)/(?P<lat_p95_us>[\d\.]+)/(?P<lat_p99_us>[\d\.]+)\s*us"
)


def parse_perftest_output(text: str | Path) -> pd.DataFrame:
    """Parse raw console output of pivotalrabbitmq/perf-test into per-second DataFrame."""
    if isinstance(text, Path):
        content = text.read_text(encoding="utf-8")
    else:
        content = str(text)
    rows: list[dict[str, float]] = []

    for line in content.splitlines():
        line = line.strip()
        # Skip summary lines or lines without "time:"
        if not line or "total:" in line or "time:" not in line:
            continue

        m = PERFTEST_ROW_RE.search(line)
        if m:
            d = m.groupdict()
            rows.append({
                "t_s": float(d["t_s"]),
                "send_rate": float(d["send_rate"]),
                "recv_rate": float(d["recv_rate"]),
                "lat_min_us": float(d["lat_min_us"]),
                "lat_median_us": float(d["lat_median_us"]),
                "lat_p75_us": float(d["lat_p75_us"]),
                "lat_p95_us": float(d["lat_p95_us"]),
                "lat_p99_us": float(d["lat_p99_us"]),
            })

    return pd.DataFrame(
        rows,
        columns=[
            "t_s",
            "send_rate",
            "recv_rate",
            "lat_min_us",
            "lat_median_us",
            "lat_p75_us",
            "lat_p95_us",
            "lat_p99_us",
        ],
    )


class PerfTestRunner:
    """Invokes pivotalrabbitmq/perf-test container and parses output metrics."""

    pass
