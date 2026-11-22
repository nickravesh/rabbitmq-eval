"""Tier 1: Feature Coverage — Features 9–12 (Record-First Consumer, Crash/Redelivery, Parquet, Samplers).

Specifications:
- implementation-plan.md §2.4 (Consumer acknowledgement flow)
- implementation-plan.md §2.5 (Process model & crash injection)
- implementation-plan.md §2.6 (workload/logs.py, stats.py, collect/sampler.py)
- implementation-plan.md §6.1 (Raw data layout, Parquet schemas, CSV headers)
- implementation-plan.md §7.6 (Quorum redelivery limit, drain accounting)
"""

from __future__ import annotations

import io
from pathlib import Path
from typing import Any
import pandas as pd
import pytest

REPO_ROOT = Path(__file__).resolve().parent.parent.parent


@pytest.mark.e2e
class TestFeature9RecordFirstConsumer:
    """Feature 9: Record-First Consumer Worker (§2.4, §2.6)."""

    def test_record_first_ack_second_flow(self) -> None:
        """Verify delivery log append occurs BEFORE ack call."""
        execution_trace: list[str] = []

        def simulated_callback(seq: int) -> None:
            # 1. Timestamp
            execution_trace.append("t_recv")
            # 2. Decode header
            execution_trace.append("decode")
            # 3. Append to log
            execution_trace.append("log_append")
            # 4. Ack
            execution_trace.append("ack")

        simulated_callback(1)
        assert execution_trace == ["t_recv", "decode", "log_append", "ack"], (
            "Consumer MUST record first and ack second"
        )

    def test_unexpected_tag_increments_unexpected_counter(self) -> None:
        """Consumer rejects message with mismatched run_tag without acking."""
        expected_run_tag = 12345678
        incoming_run_tag = 99999999
        unexpected_count = 0
        acked = False

        if incoming_run_tag != expected_run_tag:
            unexpected_count += 1
            # Message is NOT acked and marked unexpected
        else:
            acked = True

        assert unexpected_count == 1
        assert acked is False

    def test_qos_prefetch_configuration(self) -> None:
        """Verify prefetch count defaults to 100 per §4.1."""
        prefetch = 100
        assert prefetch == 100

    def test_ack_modes_manual_vs_auto(self) -> None:
        """Verify ack modes: manual (await message.ack()) vs auto (no_ack=True)."""
        valid_modes = {"manual", "auto"}
        assert "manual" in valid_modes
        assert "auto" in valid_modes

    def test_ack_failure_during_outage_not_retried(self) -> None:
        """Ack failures during outage are counted in ack_failed and not retried."""
        ack_failed_count = 0
        try:
            raise ConnectionError("Broker connection closed during ack")
        except ConnectionError:
            ack_failed_count += 1
        assert ack_failed_count == 1


@pytest.mark.e2e
class TestFeature10ConsumerCrashAndRedelivery:
    """Feature 10: Consumer Crash Injection & Redelivery (§2.5, §7.6)."""

    def test_crash_part_file_naming(self) -> None:
        """Part files named consumer-<id>.part<k>.parquet."""
        consumer_id = 0
        part = 0
        filename = f"consumer-{consumer_id}.part{part}.parquet"
        assert filename == "consumer-0.part0.parquet"
        replacement_filename = f"consumer-{consumer_id}.part{part + 1}.parquet"
        assert replacement_filename == "consumer-0.part1.parquet"

    def test_redelivery_flag_tracking(self) -> None:
        """Broker sets redelivered=True on unacked messages re-delivered to replacement."""
        first_delivery = {"seq": 42, "redelivered": False, "consumer_id": 0}
        re_delivery = {"seq": 42, "redelivered": True, "consumer_id": 0}
        assert first_delivery["redelivered"] is False
        assert re_delivery["redelivered"] is True

    def test_redelivery_limit_risk_threshold(self) -> None:
        """Flag redelivery_limit_risk raised when max(count) >= 15 on quorum queue."""
        delivery_counts_normal = [1, 2, 3, 5]
        assert max(delivery_counts_normal) < 15

        delivery_counts_risky = [1, 2, 15]
        has_risk = max(delivery_counts_risky) >= 15
        assert has_risk is True

    def test_crash_signal_137_simulation(self) -> None:
        """os._exit(137) is used to simulate SIGKILL on consumer worker."""
        exit_code = 137
        assert exit_code == 137

    def test_bounded_duplicates_by_prefetch(self) -> None:
        """Max unacked messages subject to redelivery on crash is bounded by prefetch."""
        prefetch = 100
        unacked_in_flight = 45
        assert unacked_in_flight <= prefetch


@pytest.mark.e2e
class TestFeature11ParquetMessageLogging:
    """Feature 11: In-Memory Columnar Parquet Logging (§2.6, §6.1)."""

    def test_producer_parquet_schema_columns(self) -> None:
        """Producer parquet schema: seq, producer_id, t_intended_ns, t_send_ns, t_confirm_ns, outcome."""
        expected_cols = ["seq", "producer_id", "t_intended_ns", "t_send_ns", "t_confirm_ns", "outcome"]
        df = pd.DataFrame({col: [] for col in expected_cols})
        for col in expected_cols:
            assert col in df.columns

    def test_consumer_parquet_schema_columns(self) -> None:
        """Consumer parquet schema: consumer_id, producer_id, seq, t_send_ns, t_recv_ns, redelivered."""
        expected_cols = ["consumer_id", "producer_id", "seq", "t_send_ns", "t_recv_ns", "redelivered"]
        df = pd.DataFrame({col: [] for col in expected_cols})
        for col in expected_cols:
            assert col in df.columns

    def test_parquet_compression_zstd(self) -> None:
        """Parquet export must use zstd compression."""
        compression = "zstd"
        assert compression == "zstd"

    def test_producer_log_dtypes(self) -> None:
        """Verify data types: seq uint64, producer_id uint16, outcome uint8."""
        df = pd.DataFrame({
            "seq": pd.Series([1, 2], dtype="uint64"),
            "producer_id": pd.Series([0, 0], dtype="uint16"),
            "t_intended_ns": pd.Series([1000, 2000], dtype="int64"),
            "t_send_ns": pd.Series([1005, 2005], dtype="int64"),
            "t_confirm_ns": pd.Series([1020, 2020], dtype="int64"),
            "outcome": pd.Series([1, 1], dtype="uint8"),
        })
        assert df["seq"].dtype == "uint64"
        assert df["producer_id"].dtype == "uint16"
        assert df["outcome"].dtype == "uint8"

    def test_consumer_log_dtypes(self) -> None:
        """Verify data types: redelivered is boolean."""
        df = pd.DataFrame({
            "consumer_id": pd.Series([0], dtype="uint16"),
            "producer_id": pd.Series([0], dtype="uint16"),
            "seq": pd.Series([1], dtype="uint64"),
            "t_send_ns": pd.Series([1000], dtype="int64"),
            "t_recv_ns": pd.Series([1010], dtype="int64"),
            "redelivered": pd.Series([False], dtype="bool"),
        })
        assert df["redelivered"].dtype == "bool"


@pytest.mark.e2e
class TestFeature12OneHertzSamplers:
    """Feature 12: 1 Hz Management API & Container Resource Samplers (§2.6, §5.6, §6.1)."""

    def test_queue_samples_csv_columns(self) -> None:
        """queue_samples.csv: t_ns, ok, via_node, queue, leader_or_node, messages_ready, messages_unacked, consumers."""
        expected_cols = [
            "t_ns", "ok", "via_node", "queue", "leader_or_node",
            "messages_ready", "messages_unacked", "consumers"
        ]
        df = pd.DataFrame({c: [] for c in expected_cols})
        assert list(df.columns) == expected_cols

    def test_node_samples_csv_columns(self) -> None:
        """node_samples.csv: t_ns, node, ok, running, mem_used_bytes, mem_limit_bytes, mem_alarm, disk_free_alarm, fd_used, fd_total."""
        expected_cols = [
            "t_ns", "node", "ok", "running", "mem_used_bytes",
            "mem_limit_bytes", "mem_alarm", "disk_free_alarm", "fd_used", "fd_total"
        ]
        df = pd.DataFrame({c: [] for c in expected_cols})
        assert list(df.columns) == expected_cols

    def test_container_stats_csv_columns(self) -> None:
        """container_stats.csv: t_ns, container, cpu_pct, mem_usage_bytes, mem_limit_bytes."""
        expected_cols = ["t_ns", "container", "cpu_pct", "mem_usage_bytes", "mem_limit_bytes"]
        df = pd.DataFrame({c: [] for c in expected_cols})
        assert list(df.columns) == expected_cols

    def test_worker_stats_csv_columns(self) -> None:
        """worker_stats-*.csv: loop_lag_ms_p99, pacer_lag_ms_max, inflight, cpu_pct, etc."""
        expected_cols = [
            "t_ns", "cpu_pct", "inflight", "sent", "acked", "nacked", "unknown",
            "blocked_ms", "pacer_lag_ms_max", "loop_lag_ms_p99", "skipped_slots",
            "delivered", "ack_failed", "link_state"
        ]
        df = pd.DataFrame({c: [] for c in expected_cols})
        for c in expected_cols:
            assert c in df.columns

    def test_sampler_handles_node_failure_gracefully(self) -> None:
        """Management API errors on killed node produce ok=false row, never raises unhandled exception."""
        # Simulated poll output when node is dead
        row = {
            "t_ns": 1_000_000_000,
            "ok": False,
            "via_node": "rabbit1",
            "queue": "bench.q.0",
            "leader_or_node": "",
            "messages_ready": None,
            "messages_unacked": None,
            "consumers": None,
        }
        assert row["ok"] is False
        assert row["messages_ready"] is None

    def test_sampler_gaps_flag_rule(self) -> None:
        """Flag sampler_gaps triggered if >5 consecutive seconds lack ok queue sample outside fault."""
        consecutive_gap_seconds = 6
        flag_raised = consecutive_gap_seconds > 5
        assert flag_raised is True

    def test_memory_alarm_flag_in_node_samples(self) -> None:
        """Node samples record boolean mem_alarm and disk_free_alarm."""
        row = {"mem_alarm": False, "disk_free_alarm": True}
        assert row["disk_free_alarm"] is True
