"""Runtime environment configuration parsed from environment variables."""

from __future__ import annotations

from dataclasses import dataclass
import os


@dataclass(frozen=True)
class RuntimeEnv:
    """Parsed container and experiment runtime configuration."""

    topology: str = os.getenv("RMQ_TOPOLOGY", "single")
    network: str = os.getenv("RMQ_NETWORK", "rmqeval_default")
    broker_cpus: float = float(os.getenv("BROKER_CPUS", "1.5"))
    broker_mem: str = os.getenv("BROKER_MEM", "2g")
    bench_cpus: float = float(os.getenv("BENCH_CPUS", "3"))
    rate_scale: float = float(os.getenv("RATE_SCALE", "1.0"))


def load_runtime_env() -> RuntimeEnv:
    """Load RuntimeEnv from environment variables."""
    return RuntimeEnv()


def amqp_endpoint(node: str = "rabbit1", via_toxiproxy: bool = False) -> str:
    """Resolve AMQP URI for broker node directly or through toxiproxy."""
    if via_toxiproxy:
        return f"amqp://bench:bench@toxiproxy:8474/"
    return f"amqp://bench:bench@{node}:5672/"


def mgmt_base_url(node: str = "rabbit1") -> str:
    """Resolve HTTP Management API base URL for broker node."""
    return f"http://bench:bench@{node}:15672/api"
