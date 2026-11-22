"""Tier 1 E2E tests for Features 9–11: Consumer, Crash Injection, and Parquet Logging."""

from __future__ import annotations

from pathlib import Path
import pandas as pd
import pyarrow.parquet as pq
import pytest

from rmqbench.workload.control import WorkerControl
from rmqbench.workload.logs import DeliveryLog, PublishLog
from rmqbench.workload.stats import WORKER_STATS_COLUMNS, WorkerStatsMonitor

pytestmark = pytest.mark.e2e


def test_publish_log_append_and_length() -> None:
    """Feature 11: PublishLog in-memory array buffers track row counts."""
    log = PublishLog()
    assert len(log) == 0
    for i in range(10):
        log.append(seq=i, producer_id=0, t_intended_ns=1000, t_send_ns=1000, t_confirm_ns=2000, outcome=1)
    assert len(log) == 10


def test_publish_log_flush_parquet_schema(tmp_path: Path) -> None:
    """Feature 11: PublishLog Parquet file matches §6.1 schema."""
    log = PublishLog()
    for i in range(50):
        log.append(seq=i, producer_id=1, t_intended_ns=1000, t_send_ns=1005, t_confirm_ns=2010, outcome=1)

    out_file = tmp_path / "producer-0.parquet"
    log.flush_parquet(out_file)
    assert out_file.exists()

    table = pq.read_table(out_file)
    expected_cols = ["seq", "producer_id", "t_intended_ns", "t_send_ns", "t_confirm_ns", "outcome"]
    assert table.column_names == expected_cols
    assert len(table) == 50


def test_publish_log_compression_zstd(tmp_path: Path) -> None:
    """Feature 11: Parquet files are written with zstd compression per §2.6."""
    log = PublishLog()
    log.append(seq=0, producer_id=0, t_intended_ns=0, t_send_ns=0, t_confirm_ns=0, outcome=1)
    out_file = tmp_path / "test_zstd.parquet"
    log.flush_parquet(out_file, compression="zstd")

    meta = pq.read_metadata(out_file)
    assert meta.row_group(0).column(0).compression.upper() == "ZSTD"


def test_delivery_log_append_and_length() -> None:
    """Feature 11: DeliveryLog tracks consumer deliveries in-memory."""
    log = DeliveryLog()
    assert len(log) == 0
    for i in range(25):
        log.append(consumer_id=0, producer_id=0, seq=i, t_send_ns=100, t_recv_ns=200, redelivered=False)
    assert len(log) == 25


def test_delivery_log_flush_parquet_schema(tmp_path: Path) -> None:
    """Feature 11: DeliveryLog Parquet file matches §6.1 schema."""
    log = DeliveryLog()
    for i in range(30):
        log.append(consumer_id=0, producer_id=0, seq=i, t_send_ns=100, t_recv_ns=250, redelivered=(i % 5 == 0))

    out_file = tmp_path / "consumer-0.part0.parquet"
    log.flush_parquet(out_file)
    assert out_file.exists()

    table = pq.read_table(out_file)
    expected_cols = ["consumer_id", "producer_id", "seq", "t_send_ns", "t_recv_ns", "redelivered"]
    assert table.column_names == expected_cols
    assert len(table) == 30


def test_delivery_log_redelivered_boolean_flag(tmp_path: Path) -> None:
    """Feature 10 & 11: DeliveryLog preserves redelivered boolean flag in Parquet."""
    log = DeliveryLog()
    log.append(consumer_id=0, producer_id=0, seq=1, t_send_ns=100, t_recv_ns=200, redelivered=False)
    log.append(consumer_id=0, producer_id=0, seq=1, t_send_ns=100, t_recv_ns=300, redelivered=True)

    out_file = tmp_path / "redelivered.parquet"
    log.flush_parquet(out_file)
    df = pd.read_parquet(out_file)
    assert df["redelivered"].iloc[0] == False
    assert df["redelivered"].iloc[1] == True


def test_worker_stats_csv_header_schema(tmp_path: Path) -> None:
    """Feature 11: WorkerStatsMonitor writes all 16 required columns of §6.1."""
    stat_file = tmp_path / "worker_stats-producer0.csv"
    WorkerStatsMonitor(stat_file, role="producer", worker_id=0)
    assert stat_file.exists()

    df = pd.read_csv(stat_file)
    for col in WORKER_STATS_COLUMNS:
        assert col in df.columns, f"Missing column {col} in worker_stats"


def test_worker_stats_record_row(tmp_path: Path) -> None:
    """Feature 11: WorkerStatsMonitor records telemetry row to CSV."""
    stat_file = tmp_path / "worker_stats-consumer0.csv"
    monitor = WorkerStatsMonitor(stat_file, role="consumer", worker_id=0)
    monitor.record_row(
        t_ns=1_000_000_000,
        cpu_pct=15.5,
        delivered=500.0,
        ack_failed=0.0,
        link_state="UP",
    )

    df = pd.read_csv(stat_file)
    assert len(df) == 1
    assert df["role"].iloc[0] == "consumer"
    assert df["cpu_pct"].iloc[0] == 15.5
    assert df["delivered"].iloc[0] == 500.0
    assert df["link_state"].iloc[0] == "UP"


def test_worker_stats_role_producer(tmp_path: Path) -> None:
    """Feature 11: Producer worker telemetry records producer-specific metrics."""
    stat_file = tmp_path / "worker_stats-producer1.csv"
    monitor = WorkerStatsMonitor(stat_file, role="producer", worker_id=1)
    monitor.record_row(inflight=50.0, sent=1000.0, acked=1000.0, pacer_lag_ms_max=0.5)

    df = pd.read_csv(stat_file)
    assert df["inflight"].iloc[0] == 50.0
    assert df["sent"].iloc[0] == 1000.0
    assert df["pacer_lag_ms_max"].iloc[0] == 0.5


def test_worker_stats_role_consumer(tmp_path: Path) -> None:
    """Feature 11: Consumer worker telemetry records consumer-specific metrics."""
    stat_file = tmp_path / "worker_stats-consumer1.csv"
    monitor = WorkerStatsMonitor(stat_file, role="consumer", worker_id=1)
    monitor.record_row(delivered=800.0, ack_failed=2.0)

    df = pd.read_csv(stat_file)
    assert df["delivered"].iloc[0] == 800.0
    assert df["ack_failed"].iloc[0] == 2.0


def test_worker_control_stop_event() -> None:
    """Feature 9: WorkerControl stop_event signals worker termination."""
    control = WorkerControl()
    assert not control.stop_event.is_set()
    control.request_stop()
    assert control.stop_event.is_set()


def test_worker_control_drain_event() -> None:
    """Feature 9: WorkerControl drain_event signals publisher drain phase."""
    control = WorkerControl()
    assert not control.drain_event.is_set()
    control.request_drain()
    assert control.drain_event.is_set()


def test_worker_control_crash_event() -> None:
    """Feature 10: WorkerControl crash_event signals consumer crash injection."""
    control = WorkerControl()
    assert not control.crash_event.is_set()
    control.request_crash()
    assert control.crash_event.is_set()


def test_worker_control_ready_event() -> None:
    """Feature 9: WorkerControl ready_event signals child process startup."""
    control = WorkerControl()
    assert not control.ready_event.is_set()
    control.set_ready()
    assert control.ready_event.is_set()


def test_worker_control_independent_events() -> None:
    """Feature 9 & 10: Triggering one control event does not affect others."""
    control = WorkerControl()
    control.request_crash()
    assert control.crash_event.is_set()
    assert not control.stop_event.is_set()
    assert not control.drain_event.is_set()


def test_publish_log_multiple_flushes(tmp_path: Path) -> None:
    """Feature 11: Multiple flushes produce independent Parquet files."""
    log1 = PublishLog()
    log1.append(seq=0, producer_id=0, t_intended_ns=0, t_send_ns=0, t_confirm_ns=0, outcome=1)
    f1 = tmp_path / "part0.parquet"
    log1.flush_parquet(f1)

    log2 = PublishLog()
    log2.append(seq=1, producer_id=0, t_intended_ns=1, t_send_ns=1, t_confirm_ns=1, outcome=1)
    f2 = tmp_path / "part1.parquet"
    log2.flush_parquet(f2)

    assert f1.exists() and f2.exists()
    assert pq.read_table(f1)["seq"].to_pylist() == [0]
    assert pq.read_table(f2)["seq"].to_pylist() == [1]


def test_delivery_log_multiple_flushes(tmp_path: Path) -> None:
    """Feature 11: Consumer logs flushed across part files maintain sequential delivery data."""
    log1 = DeliveryLog()
    log1.append(consumer_id=0, producer_id=0, seq=10, t_send_ns=10, t_recv_ns=20)
    f1 = tmp_path / "consumer.part0.parquet"
    log1.flush_parquet(f1)

    log2 = DeliveryLog()
    log2.append(consumer_id=0, producer_id=0, seq=11, t_send_ns=11, t_recv_ns=22)
    f2 = tmp_path / "consumer.part1.parquet"
    log2.flush_parquet(f2)

    assert pq.read_table(f1)["seq"].to_pylist() == [10]
    assert pq.read_table(f2)["seq"].to_pylist() == [11]


def test_worker_stats_link_state_transitions(tmp_path: Path) -> None:
    """Feature 9 & 11: WorkerStatsMonitor records link state transitions."""
    stat_file = tmp_path / "link_states.csv"
    monitor = WorkerStatsMonitor(stat_file, role="producer")
    monitor.record_row(link_state="UP")
    monitor.record_row(link_state="DOWN")
    monitor.record_row(link_state="RECONNECTING")
    monitor.record_row(link_state="UP")

    df = pd.read_csv(stat_file)
    assert df["link_state"].tolist() == ["UP", "DOWN", "RECONNECTING", "UP"]
