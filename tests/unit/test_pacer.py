"""Alias and additional unit tests for pacing and rate profile per §7.1 and §8 Phase 1."""

from __future__ import annotations

import asyncio
import time
from pathlib import Path
from typing import Any
from unittest.mock import AsyncMock, MagicMock, patch

import pamqp.commands as pcmd
import pyarrow.parquet as pq
import pytest
from aio_pika.exceptions import DeliveryError, PublishError

from rmqbench.workload.control import WorkerControl
from rmqbench.workload.logs import OUTCOME_NACKED, OUTCOME_RETURNED
from rmqbench.workload.pacing import Pacer, RateProfile
from rmqbench.workload.producer import ProducerConfig, producer_main
from tests.unit.test_pacing import *


def test_pacer_next_wakeup_ns() -> None:
    """Verify next_wakeup_ns computes monotonic wakeup timestamp for next due slot."""
    t0 = 1_000_000_000_000
    profile = RateProfile(base_rate=1000.0)
    pacer = Pacer(profile=profile, t_zero_ns=t0)
    # At 1000 msg/s, slot interval is 1 ms (1_000_000 ns)
    assert pacer.next_wakeup_ns() == t0 + 1_000_000

    # Advance one slot
    due = pacer.due(t0 + 1_000_000)
    assert len(due) == 1
    assert pacer.next_wakeup_ns() == t0 + 2_000_000


def test_rate_profile_ramp() -> None:
    """Verify linear ramp interpolation in RateProfile."""
    profile = RateProfile(
        base_rate=500.0,
        warmup_s=10.0,
        ramp_from_rate=100.0,
        ramp_to_rate=500.0,
        ramp_duration_s=20.0,
    )
    # Before warmup finishes
    assert profile.rate_at(5.0) == 100.0
    # At warmup end (ramp start)
    assert profile.rate_at(10.0) == 100.0
    # Midway through ramp
    assert profile.rate_at(20.0) == 300.0
    # At ramp end
    assert profile.rate_at(30.0) == 500.0
    # After ramp end
    assert profile.rate_at(40.0) == 500.0


def test_rate_profile_from_workload_n_producers() -> None:
    """Verify from_workload with n_producers positional and keyword."""
    w = {"rate_total": 2000, "producers": 2}
    p1 = RateProfile.from_workload(w, 4)
    assert p1.base_rate == 500.0

    p2 = RateProfile.from_workload(w, warmup_s=5.0)
    assert p2.base_rate == 1000.0
    assert p2.warmup_s == 5.0


def test_publish_error_is_subclass_of_delivery_error() -> None:
    """Verify PublishError inherits from DeliveryError in aio_pika exceptions hierarchy."""
    assert issubclass(PublishError, DeliveryError)


@pytest.mark.asyncio
async def test_producer_publish_error_produces_outcome_returned(tmp_path: Path) -> None:
    """Verify raising PublishError produces OUTCOME_RETURNED and t_confirm == 0."""
    cfg = ProducerConfig(
        run_id="test-publish-error-returned",
        producer_id=0,
        endpoints=[("127.0.0.1", 5672)],
        queue_names=["test-queue"],
        profile=RateProfile(base_rate=100.0),
        size_bytes=64,
        padding_seed=1,
        confirms=True,
        persistent=False,
        max_inflight=10,
        confirm_timeout_s=1.0,
        heartbeat_s=10,
        out_dir=tmp_path,
    )
    ctl = WorkerControl(1, 0, use_mp=False)
    ctl.t_start_ns = time.monotonic_ns() - 100_000

    mock_return = MagicMock()
    mock_return.delivery = pcmd.Basic.Return()
    pub_err = PublishError(mock_return, None)

    async def fake_publish(*args: Any, **kwargs: Any) -> None:
        ctl.stop_event.set()
        raise pub_err

    mock_exchange = AsyncMock()
    mock_exchange.publish = AsyncMock(side_effect=fake_publish)
    mock_channel = AsyncMock()
    mock_channel.get_exchange = AsyncMock(return_value=mock_exchange)
    mock_conn = MagicMock()
    mock_conn.channel = AsyncMock(return_value=mock_channel)

    class MockAmqpLink:
        def __init__(self, *args: Any, **kwargs: Any) -> None:
            self.state = "UP"

        async def connect_forever(self, on_up: Any, stop: asyncio.Event) -> None:
            await on_up(mock_conn)
            await stop.wait()

    with patch("rmqbench.workload.producer.AmqpLink", MockAmqpLink):
        await producer_main(cfg, ctl)

    tbl = pq.read_table(tmp_path / "producer-0.parquet").to_pydict()
    assert len(tbl["outcome"]) >= 1
    assert tbl["outcome"][0] == OUTCOME_RETURNED
    assert tbl["t_confirm_ns"][0] == 0


@pytest.mark.asyncio
async def test_producer_delivery_error_produces_outcome_nacked(tmp_path: Path) -> None:
    """Verify raising DeliveryError produces OUTCOME_NACKED and t_confirm > 0."""
    cfg = ProducerConfig(
        run_id="test-delivery-error-nacked",
        producer_id=0,
        endpoints=[("127.0.0.1", 5672)],
        queue_names=["test-queue"],
        profile=RateProfile(base_rate=100.0),
        size_bytes=64,
        padding_seed=1,
        confirms=True,
        persistent=False,
        max_inflight=10,
        confirm_timeout_s=1.0,
        heartbeat_s=10,
        out_dir=tmp_path,
    )
    ctl = WorkerControl(1, 0, use_mp=False)
    ctl.t_start_ns = time.monotonic_ns() - 100_000

    del_err = DeliveryError(None, None)

    async def fake_publish(*args: Any, **kwargs: Any) -> None:
        ctl.stop_event.set()
        raise del_err

    mock_exchange = AsyncMock()
    mock_exchange.publish = AsyncMock(side_effect=fake_publish)
    mock_channel = AsyncMock()
    mock_channel.get_exchange = AsyncMock(return_value=mock_exchange)
    mock_conn = MagicMock()
    mock_conn.channel = AsyncMock(return_value=mock_channel)

    class MockAmqpLink:
        def __init__(self, *args: Any, **kwargs: Any) -> None:
            self.state = "UP"

        async def connect_forever(self, on_up: Any, stop: asyncio.Event) -> None:
            await on_up(mock_conn)
            await stop.wait()

    with patch("rmqbench.workload.producer.AmqpLink", MockAmqpLink):
        await producer_main(cfg, ctl)

    tbl = pq.read_table(tmp_path / "producer-0.parquet").to_pydict()
    assert len(tbl["outcome"]) >= 1
    assert tbl["outcome"][0] == OUTCOME_NACKED
    assert tbl["t_confirm_ns"][0] > 0

