"""Tier 3: Pairwise & Cross-Feature Combinations.

Covers cross-feature interactions across workload, faults, topologies, and metrics:
1. Pacer + Codec roundtrip: generated timestamps packed into Header, unpacked and verified.
2. Codec + Parquet Logs: encoded batches written to PublishLog and DeliveryLog, flushed to Parquet.
3. Parquet Logs + Metric Loader: flushed files loaded into RunData via load_run.
4. RunData + Latency Stats: loaded RunData fed into latency_stats() verifying nearest-rank percentiles.
5. RunData + Throughput Binning: loaded RunData fed into bin_rates() verifying 1 Hz bins.
6. Spec Loader + Grid Expander: YAML spec expanded into list[RunConfig].
7. Grid Expander + Plan Builder: expanded configs converted to randomized RunItem blocks.
8. Plan Builder + Batch Resumption: planned items filtered by pending_items() against completed runs.
9. Fault Injector + Event Log: fault actions recorded into EventLog and verified by read_events().
10. Sampler + Flags Calculator: ingested sampler data with >5s gap raising sampler_gaps flag.
11. PerfTest Parser + Summary: parsed PerfTest output verifies published/consumed rates.
12. CLI + Spec Validation: CliRunner validating experiments/ specs.
13. Pacer + WorkerStatsMonitor: loop times and lag calculation recorded and flushed to CSV.
14. Topology Spec + BrokerEnvironment Config: declare_topology queue arguments verified.
15. Recovery Calculator + Event Log: compute_recovery correctly calculates outage from fault events.
16. Reliability Accounting + Duplicate Detection: account() accurately detects redelivered duplicates.
17. Reliability Accounting + Lost Message Detection: account() accurately detects unconfirmed/undelivered loss.
18. Sustainability Spec + RunData Evaluator: is_sustainable() evaluates consumption ratio and growth.
19. Aggregate Configs + Grouped Summary: aggregate_configs() calculates multi-run stats.
20. Pacer Lag + Flags Classification: broker-limited vs client-limited flag logic.
21. Pooled CDF + Multi-Rep CDF: pooled_cdf() merges distributions across reps.
22. Dynamic Target Resolver + Fault Step: resolve_target() handles symbolic targets.
23. Drain Complete Condition: consecutive zero depth polling logic.
24. CLI Plan Command + Plan File: CliRunner plan command writes valid plan file.
"""

from __future__ import annotations

import json
from pathlib import Path
import numpy as np
import pandas as pd
import pyarrow.parquet as pq
import pytest
from typer.testing import CliRunner

from rmqbench.cli import app
from rmqbench.collect.events import EVENT_NAMES, EventLog, read_events
from rmqbench.environment import BrokerEnvironment
from rmqbench.faults.injector import FaultInjector, FaultStep
from rmqbench.metrics.aggregate import aggregate_configs
from rmqbench.metrics.flags import is_valid, run_flags
from rmqbench.metrics.latency import latency_stats, pooled_cdf
from rmqbench.metrics.load import RunData, load_run
from rmqbench.metrics.recovery import compute_recovery
from rmqbench.metrics.reliability import account
from rmqbench.metrics.throughput import bin_rates, is_sustainable
from rmqbench.perftest import parse_perftest_output
from rmqbench.plan import build_plan, pending_items, write_plan
from rmqbench.spec import (
    ExperimentSpec,
    RunConfig,
    SustainSpec,
    expand_grid,
    load_spec,
    validate_spec,
)
from rmqbench.workload.codec import Header, decode, encode, make_padding, run_tag_of
from rmqbench.workload.logs import DeliveryLog, PublishLog
from rmqbench.workload.pacing import Pacer, RateProfile
from rmqbench.workload.stats import WorkerStatsMonitor
from tests.fixtures.synthetic_run_builder import SyntheticRunBuilder, empty_workers_df

REPO_ROOT = Path(__file__).resolve().parent.parent.parent


@pytest.mark.e2e
class TestTier3CrossFeatureCombinations:
    """Pairwise and multi-feature interaction test cases (Total >= 20)."""

    def test_combo_1_pacer_codec_roundtrip(self) -> None:
        """Combination 1: Pacer + Codec timestamps packed and decoded."""
        profile = RateProfile.from_workload(
            {"pattern": "steady", "rate_total": 500.0, "producers": 1, "warmup_s": 0.0, "duration_s": 1.0},
            warmup_s=0.0,
        )
        t_base = 1_000_000_000
        pacer = Pacer(profile, t_zero_ns=t_base, warmup_s=0.0, duration_s=1.0)
        slots = pacer.due(t_base + 10_000_000)  # 10 ms -> 5 slots at 500 msg/s
        assert len(slots) == 5

        tag = run_tag_of("combo_test_1")
        padding = make_padding(size_bytes=64, seed=42)
        for i, t_intended in enumerate(slots):
            t_send = t_intended + 50_000
            buf = encode(padding, run_tag=tag, producer_id=1, seq=i + 1, t_send_ns=t_send, t_intended_ns=t_intended)
            assert len(buf) == 64
            decoded = decode(buf)
            assert decoded.seq == i + 1
            assert decoded.producer_id == 1
            assert decoded.run_tag == tag
            assert decoded.t_intended_ns == t_intended
            assert decoded.t_send_ns == t_send

    def test_combo_2_codec_parquet_logs_flush(self, tmp_path: Path) -> None:
        """Combination 2: Encoded messages logged into PublishLog/DeliveryLog and flushed to Parquet."""
        pub_log = PublishLog()
        deliv_log = DeliveryLog()

        t_base = 1_000_000_000
        for i in range(50):
            t_send = t_base + i * 1_000_000
            t_confirm = t_send + 500_000
            pub_log.append(seq=i + 1, producer_id=0, t_intended_ns=t_send, t_send_ns=t_send, t_confirm_ns=t_confirm, outcome=1)
            deliv_log.append(consumer_id=0, producer_id=0, seq=i + 1, t_send_ns=t_send, t_recv_ns=t_confirm + 200_000, redelivered=False)

        pub_file = tmp_path / "producer-0.parquet"
        deliv_file = tmp_path / "consumer-0.parquet"
        pub_log.flush_parquet(pub_file)
        deliv_log.flush_parquet(deliv_file)

        assert pub_file.exists()
        assert deliv_file.exists()

        pub_table = pq.read_table(pub_file)
        deliv_table = pq.read_table(deliv_file)

        assert "seq" in pub_table.column_names
        assert "outcome" in pub_table.column_names
        assert "redelivered" in deliv_table.column_names
        assert pub_table.num_rows == 50
        assert deliv_table.num_rows == 50

    def test_combo_3_parquet_logs_metric_loader(self, tmp_path: Path) -> None:
        """Combination 3: Parquet logs written and loaded via load_run()."""
        run_dir = tmp_path / "run_001"
        run_dir.mkdir(parents=True)

        pub_log = PublishLog()
        deliv_log = DeliveryLog()

        t0 = 2_000_000_000
        for i in range(30):
            t_s = t0 + i * 1_000_000
            pub_log.append(seq=i + 1, producer_id=0, t_intended_ns=t_s, t_send_ns=t_s, t_confirm_ns=t_s + 100_000, outcome=1)
            deliv_log.append(consumer_id=0, producer_id=0, seq=i + 1, t_send_ns=t_s, t_recv_ns=t_s + 200_000, redelivered=False)

        pub_log.flush_parquet(run_dir / "producer-0.parquet")
        deliv_log.flush_parquet(run_dir / "consumer-0.parquet")

        EventLog(run_dir / "events-bench.jsonl").emit("t_start")
        (run_dir / "queue_samples.csv").write_text("t_ns,ok,via_node,queue,leader_or_node,messages_ready,messages_unacked,consumers\n")
        (run_dir / "node_samples.csv").write_text("t_ns,node,ok,running,mem_used_bytes,mem_limit_bytes,mem_alarm,disk_free_alarm,fd_used,fd_total\n")
        (run_dir / "container_stats.csv").write_text("t_ns,container,cpu_pct,mem_usage_bytes,mem_limit_bytes\n")
        (run_dir / "worker_stats.csv").write_text("t_ns,role,worker_id,cpu_pct,inflight,sent,acked,nacked,unknown,blocked_ms,pacer_lag_ms_max,loop_lag_ms_p99,skipped_slots,delivered,ack_failed,link_state\n")
        (run_dir / "meta.json").write_text(json.dumps({"run_id": "run_001", "topology": "single", "rate_total": 500}))

        run_data = load_run(run_dir)
        assert run_data.run_id == "run_001"
        assert len(run_data.pub) == 30
        assert len(run_data.deliv) == 30

    def test_combo_4_rundata_latency_stats(self) -> None:
        """Combination 4: RunData latency stats computed with nearest rank percentiles."""
        b = SyntheticRunBuilder("combo_4")
        b.set_workload(warmup_s=0.0, duration_s=2.0)
        t0 = b.t0
        for i in range(1000):
            t_s = t0 + i * 1_000_000
            # 1ms to 1000ms latency
            lat_ns = (i + 1) * 1_000_000
            b.add_pub_row(seq=i + 1, t_intended_ns=t_s, t_send_ns=t_s, t_confirm_ns=t_s + 100_000, outcome=1)
            b.add_deliv_row(seq=i + 1, t_send_ns=t_s, t_recv_ns=t_s + lat_ns)

        run_data = b.build()
        stats = latency_stats(run_data)

        assert stats["n"] == 1000
        assert stats["p50"] == pytest.approx(500.0, abs=1.0)
        assert stats["p99"] == pytest.approx(990.0, abs=1.0)
        assert stats["p999"] == pytest.approx(999.0, abs=1.0)

    def test_combo_5_rundata_throughput_binning(self) -> None:
        """Combination 5: RunData binned throughput calculates 1 Hz rate."""
        b = SyntheticRunBuilder("combo_5")
        t0 = b.t0
        for s in range(5):
            for i in range(100):
                t_s = t0 + s * 1_000_000_000 + i * 10_000_000
                b.add_pub_row(seq=s * 100 + i + 1, t_intended_ns=t_s, t_send_ns=t_s, t_confirm_ns=t_s + 5_000_000, outcome=1)
                b.add_deliv_row(seq=s * 100 + i + 1, t_send_ns=t_s, t_recv_ns=t_s + 6_000_000)

        run_data = b.build()
        binned = bin_rates(run_data)
        assert len(binned) >= 5
        mean_pub = binned["published"].iloc[:5].mean()
        assert 95.0 <= mean_pub <= 105.0

    def test_combo_6_spec_loader_grid_expansion(self) -> None:
        """Combination 6: Spec YAML loaded and expanded into RunConfig matrix."""
        spec_file = REPO_ROOT / "experiments" / "smoke_single.yaml"
        spec = load_spec(spec_file)
        configs = expand_grid(spec)
        assert len(configs) >= 1
        for cfg in configs:
            assert isinstance(cfg, RunConfig)
            assert cfg.topology in {"single", "cluster3"}
            assert cfg.queue.type in {"classic", "quorum"}

    def test_combo_7_grid_expander_plan_builder(self) -> None:
        """Combination 7: Expanded configs built into deterministic randomized plan."""
        spec_file = REPO_ROOT / "experiments" / "smoke_single.yaml"
        spec = load_spec(spec_file)
        configs = expand_grid(spec)

        plan1 = build_plan(configs, reps=3, seed=999)
        plan2 = build_plan(configs, reps=3, seed=999)
        plan3 = build_plan(configs, reps=3, seed=123)

        assert len(plan1) == len(configs) * 3
        assert [it.run_id for it in plan1] == [it.run_id for it in plan2]
        if len(plan1) > 1:
            assert [it.run_id for it in plan1] != [it.run_id for it in plan3] or len(configs) == 1

    def test_combo_8_plan_builder_batch_resumption(self, tmp_path: Path) -> None:
        """Combination 8: Plan builder + pending_items() filter for completed runs."""
        spec = load_spec(REPO_ROOT / "experiments" / "smoke_single.yaml")
        configs = expand_grid(spec)
        plan = build_plan(configs, reps=4, seed=42)

        for item in plan[:2]:
            item_dir = tmp_path / item.run_id
            item_dir.mkdir(parents=True)
            (item_dir / "run_complete.json").write_text(json.dumps({"status": "ok"}))

        pending = pending_items(plan, tmp_path)
        assert len(pending) == len(plan) - 2
        assert pending[0].run_id == plan[2].run_id

    def test_combo_9_fault_injector_event_log(self, tmp_path: Path) -> None:
        """Combination 9: FaultInjector step recorded in EventLog and parsed back."""
        log_file = tmp_path / "events.jsonl"
        log = EventLog(log_file, src="fault")
        log.emit("t_start")
        log.emit("t_fault")
        log.emit("fault_step", action="kill", target="rabbit2")

        events = read_events(log_file)
        assert len(events) == 3
        assert all(ev["event"] in EVENT_NAMES for ev in events)
        fault_rows = [ev for ev in events if ev["event"] == "fault_step"]
        assert len(fault_rows) == 1
        assert fault_rows[0]["data"]["action"] == "kill"
        assert fault_rows[0]["data"]["target"] == "rabbit2"

    def test_combo_10_sampler_gaps_flags_detection(self) -> None:
        """Combination 10: Sampler gaps (>5s) detected and flagged."""
        b = SyntheticRunBuilder("combo_10")
        t0 = 1_000_000_000
        for i in range(100):
            t_s = t0 + i * 10_000_000
            b.add_pub_row(seq=i + 1, t_intended_ns=t_s, t_send_ns=t_s, t_confirm_ns=t_s + 1_000_000, outcome=1)
            b.add_deliv_row(seq=i + 1, t_send_ns=t_s, t_recv_ns=t_s + 2_000_000)

        # Inject sample gap: sample 1 at t0, sample 2 at t0 + 7 seconds (> 5.0s)
        b.add_queue_sample(t_ns=t0, messages_ready=0, messages_unacked=0)
        b.add_queue_sample(t_ns=t0 + 7_000_000_000, messages_ready=0, messages_unacked=0)

        run_data = b.build()
        flags = run_flags(run_data)
        assert "sampler_gaps" in flags
        assert is_valid(flags) is True

    def test_combo_11_perftest_parser_summary(self) -> None:
        """Combination 11: PerfTest output parser extracts rate metrics."""
        sample_path = REPO_ROOT / "tests" / "fixtures" / "perftest_2.26.0_sample.txt"
        df_parsed = parse_perftest_output(sample_path)
        assert "send_rate" in df_parsed.columns
        assert "recv_rate" in df_parsed.columns
        assert len(df_parsed) > 0
        assert df_parsed["send_rate"].mean() > 0.0
        assert df_parsed["recv_rate"].mean() > 0.0

    def test_combo_12_cli_spec_validation_runner(self) -> None:
        """Combination 12: CLI validate-spec executes on experiment files."""
        runner = CliRunner()
        single_spec = str(REPO_ROOT / "experiments" / "smoke_single.yaml")
        res1 = runner.invoke(app, ["validate-spec", single_spec])
        assert res1.exit_code == 0
        assert "VALID" in res1.stdout

        cluster_spec = str(REPO_ROOT / "experiments" / "smoke_cluster3.yaml")
        res2 = runner.invoke(app, ["validate-spec", cluster_spec])
        assert res2.exit_code == 0
        assert "VALID" in res2.stdout

    def test_combo_13_pacer_stats_monitor_lag(self, tmp_path: Path) -> None:
        """Combination 13: Pacer loop timings recorded by WorkerStatsMonitor."""
        stats_csv = tmp_path / "worker_stats.csv"
        monitor = WorkerStatsMonitor(output_file=stats_csv, role="producer", worker_id=0)
        t0 = 1_000_000_000
        monitor.record_row(t_ns=t0, pacer_lag_ms_max=65.0, sent=500.0, inflight=10.0)

        df_stats = pd.read_csv(stats_csv)
        assert len(df_stats) == 1
        assert df_stats.iloc[0]["pacer_lag_ms_max"] == 65.0
        assert df_stats.iloc[0]["role"] == "producer"

    def test_combo_14_topology_broker_environment_declaration(self) -> None:
        """Combination 14: Topology declaration creates queue config matching specs."""
        env = BrokerEnvironment(topology="cluster3")
        queues, _ = env.build_topology(
            queue_type="quorum",
            queue_count=1,
            delivery_limit=20,
        )
        q0 = queues[0]
        assert q0["name"] == "bench.q.0"
        assert q0["arguments"]["x-queue-type"] == "quorum"
        assert q0["arguments"]["x-delivery-limit"] == 20

    def test_combo_15_recovery_calculator_with_event_log(self) -> None:
        """Combination 15: EventLog fault events calculate recovery window."""
        b = SyntheticRunBuilder("combo_15")
        b.set_fault(t_fault_s=5.0, t_stop_s=20.0, warmup_s=0.0)
        t0 = b.t0
        b.add_event(t_ns=t0, src="bench", event="t_start")
        b.add_event(t_ns=t0 + 5_000_000_000, src="bench", event="t_fault")
        b.add_event(t_ns=t0 + 5_100_000_000, src="fault", event="fault_step", data={"action": "kill", "target": "rabbit1"})
        b.add_event(t_ns=t0 + 20_000_000_000, src="bench", event="producers_stop")

        # Publishes before fault (0s to 5s)
        for i in range(50):
            t_s = t0 + i * 100_000_000
            b.add_pub_row(seq=i + 1, t_intended_ns=t_s, t_send_ns=t_s, t_confirm_ns=t_s + 10_000_000, outcome=1)
            b.add_deliv_row(seq=i + 1, t_send_ns=t_s, t_recv_ns=t_s + 15_000_000)

        # Confirm outage from t=5.0s to t=8.5s (3.5s outage)
        t_resume = t0 + 8_500_000_000
        for i in range(115):  # resume at 8.5 s, run until producers stop at 20 s
            t_s = t_resume + i * 100_000_000
            b.add_pub_row(seq=51 + i, t_intended_ns=t_s, t_send_ns=t_s, t_confirm_ns=t_s + 10_000_000, outcome=1)
            b.add_deliv_row(seq=51 + i, t_send_ns=t_s, t_recv_ns=t_s + 15_000_000)

        run_data = b.build()
        rec = compute_recovery(run_data)
        assert rec is not None
        assert 3.0 <= rec["outage_s"] <= 4.0
        assert 3.0 <= rec["t_recovered_s"] <= 4.0

    def test_combo_16_reliability_duplicate_detection(self) -> None:
        """Combination 16: Duplicate redeliveries detected by reliability accounting."""
        b = SyntheticRunBuilder("combo_16")
        t0 = 1_000_000_000
        for i in range(50):
            t_s = t0 + i * 10_000_000
            b.add_pub_row(seq=i + 1, t_intended_ns=t_s, t_send_ns=t_s, t_confirm_ns=t_s + 1_000_000, outcome=1)
            b.add_deliv_row(seq=i + 1, t_send_ns=t_s, t_recv_ns=t_s + 2_000_000, redelivered=False)

        # Inject 3 redeliveries for seq 1, 2, 3
        for seq in [1, 2, 3]:
            b.add_deliv_row(seq=seq, t_send_ns=t0 + 600_000_000, t_recv_ns=t0 + 602_000_000, redelivered=True)

        run_data = b.build()
        acc = account(run_data)
        assert acc["delivered_distinct"] == 50
        assert acc["duplicates"] == 3
        assert acc["lost"] == 0

    def test_combo_17_reliability_lost_detection(self) -> None:
        """Combination 17: Lost messages accurately flagged when acked > delivered."""
        b = SyntheticRunBuilder("combo_17")
        t0 = 1_000_000_000
        for i in range(100):
            t_s = t0 + i * 10_000_000
            b.add_pub_row(seq=i + 1, t_intended_ns=t_s, t_send_ns=t_s, t_confirm_ns=t_s + 1_000_000, outcome=1)
            if i < 95:
                b.add_deliv_row(seq=i + 1, t_send_ns=t_s, t_recv_ns=t_s + 2_000_000)

        run_data = b.build()
        acc = account(run_data)
        assert acc["sent"] == 100
        assert acc["acked"] == 100
        assert acc["delivered_distinct"] == 95
        assert acc["lost"] == 5
        assert acc["delivery_ratio"] == 0.95

    def test_combo_18_sustainability_evaluator_pass_fail(self) -> None:
        """Combination 18: is_sustainable() evaluates consumption ratio threshold."""
        b_pass = SyntheticRunBuilder("combo_18_pass")
        t0 = 1_000_000_000_000
        b_pass.set_workload(rate_total=10.0, warmup_s=0.0, duration_s=10.0)
        for k in range(10):
            b_pass.add_queue_sample(t_ns=b_pass.t0 + int((k + 0.5) * 1e9))
        for i in range(100):
            t_s = t0 + i * 100_000_000
            b_pass.add_pub_row(seq=i + 1, t_intended_ns=t_s, t_send_ns=t_s, t_confirm_ns=t_s + 1_000_000, outcome=1)
            b_pass.add_deliv_row(seq=i + 1, t_send_ns=t_s, t_recv_ns=t_s + 2_000_000)
        
        pass_res, _ = is_sustainable(b_pass.build(), SustainSpec(min_consumed_ratio=0.95))
        assert pass_res is True

        b_fail = SyntheticRunBuilder("combo_18_fail")
        b_fail.set_workload(rate_total=10.0, warmup_s=0.0, duration_s=10.0)
        for k in range(10):
            b_fail.add_queue_sample(t_ns=b_fail.t0 + int((k + 0.5) * 1e9))
        for i in range(100):
            t_s = t0 + i * 100_000_000
            b_fail.add_pub_row(seq=i + 1, t_intended_ns=t_s, t_send_ns=t_s, t_confirm_ns=t_s + 1_000_000, outcome=1)
            if i < 80:
                b_fail.add_deliv_row(seq=i + 1, t_send_ns=t_s, t_recv_ns=t_s + 2_000_000)
        
        fail_res, _ = is_sustainable(b_fail.build(), SustainSpec(min_consumed_ratio=0.95))
        assert fail_res is False

    def test_combo_19_aggregate_configs_grouped_summary(self) -> None:
        """Combination 19: Multiple run results aggregated across configs."""
        b1 = SyntheticRunBuilder("c1_rep1")
        b2 = SyntheticRunBuilder("c1_rep2")
        t0 = 1_000_000_000
        for i in range(100):
            t_s = t0 + i * 10_000_000
            b1.add_pub_row(seq=i + 1, t_intended_ns=t_s, t_send_ns=t_s, t_confirm_ns=t_s + 1_000_000, outcome=1)
            b1.add_deliv_row(seq=i + 1, t_send_ns=t_s, t_recv_ns=t_s + 5_000_000)
            b2.add_pub_row(seq=i + 1, t_intended_ns=t_s, t_send_ns=t_s, t_confirm_ns=t_s + 1_000_000, outcome=1)
            b2.add_deliv_row(seq=i + 1, t_send_ns=t_s, t_recv_ns=t_s + 7_000_000)

        stat1 = latency_stats(b1.build())
        stat2 = latency_stats(b2.build())
        acc1 = account(b1.build())
        acc2 = account(b2.build())

        run_summaries = [
            {"config_id": "c1", "rep": 1, "published_msg_s_mean": 100.0, "e2e_p99_ms": stat1["p99"], "lost": acc1["lost"]},
            {"config_id": "c1", "rep": 2, "published_msg_s_mean": 100.0, "e2e_p99_ms": stat2["p99"], "lost": acc2["lost"]},
        ]
        df_summary = pd.DataFrame(run_summaries)
        agg = aggregate_configs(df_summary)
        assert len(agg) == 1
        c1_row = agg[agg["config_id"] == "c1"].iloc[0]
        assert c1_row["published_msg_s_mean_median"] == pytest.approx(100.0, abs=0.1)
        assert c1_row["lost_max"] == 0

    def test_combo_20_pacer_lag_broker_limited_vs_client_limited(self) -> None:
        """Combination 20: Pacer lag with high inflight classifies as broker-limited."""
        b_broker = SyntheticRunBuilder("combo_20_broker")
        b_broker.set_workload(warmup_s=0.0, duration_s=1.0, max_inflight=500)
        t0 = b_broker.t0
        for i in range(50):
            t_s = t0 + i * 10_000_000
            b_broker.add_pub_row(seq=i + 1, t_intended_ns=t_s, t_send_ns=t_s, t_confirm_ns=t_s + 1_000_000, outcome=1)
            b_broker.add_deliv_row(seq=i + 1, t_send_ns=t_s, t_recv_ns=t_s + 2_000_000)

        # Worker experiencing pacer lag but inflight is HIGH (broker backpressure >= 0.9 * max_inflight)
        b_broker.add_worker_stat(t_ns=t0 + 100_000_000, role="producer", pacer_lag_ms_max=75.0, inflight=480.0)
        flags_broker = run_flags(b_broker.build())
        assert "client_limited" not in flags_broker

        # Worker experiencing pacer lag with LOW inflight (producer host CPU saturated)
        b_client = SyntheticRunBuilder("combo_20_client")
        b_client.set_workload(warmup_s=0.0, duration_s=1.0, max_inflight=500)
        for i in range(50):
            t_s = t0 + i * 10_000_000
            b_client.add_pub_row(seq=i + 1, t_intended_ns=t_s, t_send_ns=t_s, t_confirm_ns=t_s + 1_000_000, outcome=1)
            b_client.add_deliv_row(seq=i + 1, t_send_ns=t_s, t_recv_ns=t_s + 2_000_000)
        b_client.add_worker_stat(t_ns=t0 + 100_000_000, role="producer", pacer_lag_ms_max=75.0, inflight=5.0)
        flags_client = run_flags(b_client.build())
        assert "client_limited" in flags_client

    def test_combo_21_pooled_cdf_multi_runs(self) -> None:
        """Combination 21: Pooled CDF across multiple valid runs combines samples."""
        b1 = SyntheticRunBuilder("combo_21_r1")
        b2 = SyntheticRunBuilder("combo_21_r2")
        b1.set_workload(warmup_s=0.0, duration_s=1.0)
        b2.set_workload(warmup_s=0.0, duration_s=1.0)
        t0 = b1.t0
        for i in range(10):
            t_s = t0 + i * 1_000_000
            b1.add_deliv_row(seq=i + 1, t_send_ns=t_s, t_recv_ns=t_s + (i + 1) * 1_000_000)
            b2.add_deliv_row(seq=i + 1, t_send_ns=t_s, t_recv_ns=t_s + (i + 11) * 1_000_000)

        df_cdf = pooled_cdf([b1.build(), b2.build()], n_points=20)
        assert not df_cdf.empty
        assert "latency_ms" in df_cdf.columns
        assert "fraction" in df_cdf.columns
        assert df_cdf["n"].iloc[0] == 20  # pooled raw samples of both runs
        assert df_cdf["latency_ms"].is_monotonic_increasing

    def test_combo_22_dynamic_target_resolver_fault_injector(self) -> None:
        """Combination 22: Symbolic fault targets resolved by FaultInjector."""
        injector = FaultInjector()
        assert injector.resolve_target("home", home_node="rabbit1") == "rabbit1"
        assert injector.resolve_target("leader", leader_node="rabbit3") == "rabbit3"
        assert injector.resolve_target("node:rabbit2") == "rabbit2"
        assert injector.resolve_target("consumer:0") == "consumer:0"

    def test_combo_23_drain_status_reliability_and_flags(self) -> None:
        """Combination 23: Drain timeout nullifies lost messages in account() and sets drain_incomplete flag."""
        b = SyntheticRunBuilder("combo_23_drain_timeout")
        t0 = 1_000_000_000
        for i in range(50):
            t_s = t0 + i * 10_000_000
            b.add_pub_row(seq=i + 1, t_intended_ns=t_s, t_send_ns=t_s, t_confirm_ns=t_s + 1_000_000, outcome=1)
            if i < 40:
                b.add_deliv_row(seq=i + 1, t_send_ns=t_s, t_recv_ns=t_s + 2_000_000)
        b.meta["drain_status"] = "timeout"
        run_data = b.build()

        acc = account(run_data)
        assert acc["lost"] is None
        assert acc["delivery_ratio"] is None

        flags = run_flags(run_data)
        assert "drain_incomplete" in flags
        # §5.6: drain_incomplete runs stay valid; they are excluded from reliability aggregates only
        assert is_valid(flags) is True

    def test_combo_24_cli_plan_generation_file(self, tmp_path: Path) -> None:
        """Combination 24: CLI plan command generates valid JSON execution plan."""
        runner = CliRunner()
        spec_path = str(REPO_ROOT / "experiments" / "smoke_single.yaml")
        out_plan = str(tmp_path / "plan.json")
        res = runner.invoke(app, ["plan", spec_path, "--out", out_plan, "--reps", "2"])
        assert res.exit_code == 0
        plan_data = json.loads(Path(out_plan).read_text())
        assert isinstance(plan_data, list)
        assert len(plan_data) >= 2
        assert "run_id" in plan_data[0]
