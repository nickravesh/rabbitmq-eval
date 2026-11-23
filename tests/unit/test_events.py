"""Unit tests for structured event logger (EV1) per §7.1."""

import json
from pathlib import Path
import pytest
from rmqbench.collect.events import CLOSED_EVENT_SET, EventLog, read_events

# The closed event list from §2.6 / §7.1, plus the two consumer-cancel events of DEV-015
EXPECTED_EVENTS = {
    "run_start",
    "env_reset_start",
    "env_reset_done",
    "topology_declared",
    "worker_ready",
    "t_start",
    "warmup_end",
    "fault_step",
    "t_fault",
    "connection_lost",
    "connection_restored",
    "consumer_cancelled",     # DEV-015
    "consumer_resubscribed",  # DEV-015
    "crash_injected",
    "producers_stop",
    "drain_start",
    "drain_done",
    "run_end",
    "run_failed",
}


def test_ev1_closed_event_set_enforcement(tmp_path: Path):
    """EV1: any emitted name outside the closed list raises ValueError."""
    log_path = tmp_path / "events.jsonl"
    logger = EventLog(path=log_path, src="orchestrator")

    # Verify that CLOSED_EVENT_SET in the module matches the specification
    assert set(CLOSED_EVENT_SET) == EXPECTED_EVENTS

    # Emitting all valid event names must succeed
    for event_name in EXPECTED_EVENTS:
        t_ns = logger.emit(event_name, test_key="val")
        assert isinstance(t_ns, int)
        assert t_ns > 0

    # Emitting an invalid event name must raise ValueError
    invalid_events = [
        "custom_event",
        "FOO_BAR",
        "producers_stopped",  # typo
        "drain_complete",     # typo vs drain_done
        "",
        "None",
    ]
    for invalid in invalid_events:
        with pytest.raises(ValueError, match="[Ee]vent|[Cc]losed"):
            logger.emit(invalid)

    # Read events back and verify structure
    events = read_events([log_path])
    assert len(events) == len(EXPECTED_EVENTS)
    for record in events:
        assert "t_ns" in record
        assert "src" in record
        assert "event" in record
        assert "data" in record
        assert record["src"] == "orchestrator"
        assert record["event"] in EXPECTED_EVENTS
