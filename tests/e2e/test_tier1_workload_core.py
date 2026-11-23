"""Tier 1 E2E tests for Features 5–8: Binary Codec, Pacer, Link, and Topology Provisioner."""

from __future__ import annotations

import pytest

from rmqbench.environment import BrokerEnvironment
from rmqbench.workload.codec import (
    HEADER,
    HEADER_SIZE,
    MAGIC,
    VERSION,
    Header,
    decode,
    encode,
    make_padding,
    run_tag_of,
)
from rmqbench.workload.link import AmqpLink
from rmqbench.workload.pacing import Pacer, RateProfile

pytestmark = pytest.mark.e2e


def test_codec_constants() -> None:
    """Feature 5: Codec structure constants match §2.3."""
    assert HEADER_SIZE == 36
    assert HEADER.size == 36
    assert MAGIC == b"RMQB"
    assert VERSION == 1


def test_codec_make_padding_deterministic() -> None:
    """Feature 5: Identical seed produces bit-identical padding."""
    p1 = make_padding(128, seed=42)
    p2 = make_padding(128, seed=42)
    assert p1 == p2
    assert len(p1) == 128 - 36


def test_codec_make_padding_distinct_seeds() -> None:
    """Feature 5: Different seeds produce distinct padding bytes."""
    p1 = make_padding(128, seed=1)
    p2 = make_padding(128, seed=2)
    assert p1 != p2


def test_codec_make_padding_size_boundary() -> None:
    """Feature 5: Exactly 64 bytes total payload produces 28 bytes padding."""
    pad = make_padding(64, seed=10)
    assert len(pad) == 28


def test_codec_make_padding_below_minimum_raises() -> None:
    """Feature 5: Size < 64 bytes raises ValueError per §2.3."""
    with pytest.raises(ValueError, match="64"):
        make_padding(63, seed=1)
    with pytest.raises(ValueError):
        make_padding(0, seed=1)


def test_codec_encode_decode_roundtrip() -> None:
    """Feature 5: Full encode/decode round trip preserves all header fields."""
    padding = make_padding(100, seed=7)
    tag = run_tag_of("exp__cfg1__r01")
    encoded = encode(
        padding=padding,
        run_tag=tag,
        producer_id=3,
        seq=1042,
        t_send_ns=1_000_000_100,
        t_intended_ns=1_000_000_000,
        flags=0,
    )
    assert len(encoded) == 100

    hdr = decode(encoded)
    assert isinstance(hdr, Header)
    assert hdr.magic == MAGIC
    assert hdr.version == VERSION
    assert hdr.producer_id == 3
    assert hdr.seq == 1042
    assert hdr.t_send_ns == 1_000_000_100
    assert hdr.t_intended_ns == 1_000_000_000
    assert hdr.run_tag == tag


def test_codec_decode_short_body_raises() -> None:
    """Feature 5: Decoding < 36 bytes raises ValueError."""
    with pytest.raises(ValueError, match="[Ss]hort|length"):
        decode(b"short_bytes")


def test_codec_decode_bad_magic_raises() -> None:
    """Feature 5: Decoding header with corrupted magic raises ValueError."""
    pad = make_padding(64, seed=1)
    valid = encode(pad, 1, 0, 1, 100, 100)
    corrupted = b"FAIL" + valid[4:]
    with pytest.raises(ValueError, match="[Mm]agic"):
        decode(corrupted)


def test_codec_decode_bad_version_raises() -> None:
    """Feature 5: Decoding header with unsupported version raises ValueError."""
    pad = make_padding(64, seed=1)
    valid = encode(pad, 1, 0, 1, 100, 100)
    corrupted = valid[:4] + bytes([99]) + valid[5:]
    with pytest.raises(ValueError, match="[Vv]ersion"):
        decode(corrupted)


def test_codec_run_tag_of_deterministic() -> None:
    """Feature 5: run_tag_of produces consistent uint32 hash from run_id."""
    tag1 = run_tag_of("smoke_single__c1__r01")
    tag2 = run_tag_of("smoke_single__c1__r01")
    assert isinstance(tag1, int)
    assert 0 <= tag1 <= 0xFFFFFFFF
    assert tag1 == tag2


def test_codec_run_tag_of_different_runs() -> None:
    """Feature 5: run_tag_of differentiates distinct run identifiers."""
    tag1 = run_tag_of("run_alpha")
    tag2 = run_tag_of("run_beta")
    assert tag1 != tag2


def test_pacer_rate_profile_steady_rate() -> None:
    """Feature 6: Steady RateProfile maintains constant rate across time."""
    prof = RateProfile(base_rate=500.0)
    assert prof.rate_at(0.0) == 500.0
    assert prof.rate_at(10.0) == 500.0
    assert prof.rate_at(60.0) == 500.0


def test_pacer_rate_profile_burst() -> None:
    """Feature 6: Burst RateProfile correctly transitions during burst interval."""
    prof = RateProfile(
        base_rate=200.0,
        burst_factor=3.0,
        burst_at_s=10.0,
        burst_duration_s=5.0,
        warmup_s=0.0,
    )
    assert prof.rate_at(5.0) == 200.0
    assert prof.rate_at(10.0) == 600.0
    assert prof.rate_at(14.999) == 600.0
    assert prof.rate_at(15.0) == 200.0


def test_pacer_due_spacing_exact() -> None:
    """Feature 6: Pacer calculates intended release times spaced by 1/rate."""
    t0 = 1_000_000_000_000
    prof = RateProfile(base_rate=1000.0)
    pacer = Pacer(profile=prof, t_zero_ns=t0)

    # 5 ms elapsed at 1000 msg/s -> 5 slots spaced by 1_000_000 ns
    slots = pacer.due(t0 + 5_000_000)
    assert len(slots) == 5
    for i in range(1, len(slots)):
        assert slots[i] - slots[i - 1] == 1_000_000


def test_pacer_skip_to_outage_drops_slots() -> None:
    """Feature 6: Pacer skip_to drops elapsed outage slots."""
    t0 = 1_000_000_000_000
    prof = RateProfile(base_rate=1000.0)
    pacer = Pacer(profile=prof, t_zero_ns=t0)

    # 1 second normal
    pacer.due(t0 + 1_000_000_000)
    # 3 second outage -> 3000 slots dropped
    dropped = pacer.skip_to(t0 + 4_000_000_000)
    assert dropped == 3000


def test_pacer_skip_to_no_catchup_burst() -> None:
    """Feature 6: Pacer due() immediately following skip_to does not emit catch-up burst."""
    t0 = 1_000_000_000_000
    prof = RateProfile(base_rate=1000.0)
    pacer = Pacer(profile=prof, t_zero_ns=t0)
    pacer.skip_to(t0 + 2_000_000_000)

    post_skip = pacer.due(t0 + 2_000_000_000)
    assert len(post_skip) <= 1


def test_amqp_link_reconnect_constants() -> None:
    """Feature 7: Link reconnection constants match §2.4 (250ms retry, 5s heartbeat)."""
    link = AmqpLink()
    assert link.retry_interval_s == 0.25
    assert link.heartbeat_s == 5


def test_amqp_link_default_url() -> None:
    """Feature 7: AmqpLink connects to rabbit1 with bench credentials by default."""
    link = AmqpLink()
    assert "bench:bench" in link.amqp_url
    assert "rabbit1:5672" in link.amqp_url


def test_broker_environment_declare_classic_queue() -> None:
    """Feature 8: Declarative topology for classic queue matches §2.4."""
    # Pure: build_topology never calls the broker (a live declare would hit a running experiment).
    env = BrokerEnvironment()
    queues, bindings = env.build_topology(queue_type="classic", queue_count=2, home_node="rabbit1")
    assert bindings[0]["exchange"] == "bench.x"
    assert len(queues) == 2
    assert queues[0]["name"] == "bench.q.0"
    assert queues[0]["arguments"]["x-queue-type"] == "classic"


def test_broker_environment_declare_quorum_queue() -> None:
    """Feature 8: Declarative topology for quorum queue sets x-queue-type=quorum."""
    env = BrokerEnvironment()
    queues, _ = env.build_topology(queue_type="quorum", queue_count=1, home_node="rabbit1")
    assert queues[0]["arguments"]["x-queue-type"] == "quorum"
