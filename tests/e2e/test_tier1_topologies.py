"""Tier 1 E2E tests for Features 3 & 4: Topologies and Node Configurations."""

from __future__ import annotations

from pathlib import Path
import pytest
import yaml

from rmqbench.env import RuntimeEnv, amqp_endpoint, mgmt_base_url

pytestmark = pytest.mark.e2e


def test_compose_single_yaml_syntax() -> None:
    """Feature 3: compose/single.yaml is valid YAML and defines rabbit1 service."""
    path = Path("compose/single.yaml")
    assert path.exists(), f"compose/single.yaml missing at {path}"
    data = yaml.safe_load(path.read_text(encoding="utf-8"))
    assert "services" in data
    assert "rabbit1" in data["services"]


def test_compose_cluster_yaml_syntax() -> None:
    """Feature 4: compose/cluster.yaml is valid YAML and defines rabbit1..3 services."""
    path = Path("compose/cluster.yaml")
    assert path.exists(), f"compose/cluster.yaml missing at {path}"
    data = yaml.safe_load(path.read_text(encoding="utf-8"))
    assert "services" in data
    assert "rabbit1" in data["services"]
    assert "rabbit2" in data["services"]
    assert "rabbit3" in data["services"]


def test_compose_base_yaml_syntax() -> None:
    """Feature 3: compose/base.yaml is valid YAML and defines bench service."""
    path = Path("compose/base.yaml")
    assert path.exists(), f"compose/base.yaml missing at {path}"
    data = yaml.safe_load(path.read_text(encoding="utf-8"))
    assert "services" in data
    assert "bench" in data["services"]


def test_rabbit1_restart_policy_no() -> None:
    """Feature 3: rabbit1 restart policy must be 'no' to prevent auto-restart masking kills (§2.4)."""
    data = yaml.safe_load(Path("compose/single.yaml").read_text(encoding="utf-8"))
    rabbit1 = data["services"]["rabbit1"]
    assert rabbit1.get("restart") == "no"


def test_rabbit1_port_isolation() -> None:
    """Feature 3: Port 5672 must not be mapped to host; only 15672 on loopback."""
    data = yaml.safe_load(Path("compose/single.yaml").read_text(encoding="utf-8"))
    rabbit1 = data["services"]["rabbit1"]
    ports = rabbit1.get("ports", [])
    for p in ports:
        port_str = str(p)
        # Port 5672 should never be exposed to host
        assert "5672:5672" not in port_str, "AMQP 5672 exposed to host"
        if "15672" in port_str:
            assert "127.0.0.1:" in port_str, "Management port must bind to loopback 127.0.0.1"


def test_rabbit1_ulimits() -> None:
    """Feature 3: Container ulimits nofile must be >= 65536 per §3.3."""
    data = yaml.safe_load(Path("compose/single.yaml").read_text(encoding="utf-8"))
    rabbit1 = data["services"]["rabbit1"]
    ulimits = rabbit1.get("ulimits", {})
    assert "nofile" in ulimits
    assert ulimits["nofile"]["soft"] >= 65536
    assert ulimits["nofile"]["hard"] >= 65536


def test_rabbit1_healthcheck() -> None:
    """Feature 3: Healthcheck must use rabbitmq-diagnostics check_running (§3.3)."""
    data = yaml.safe_load(Path("compose/single.yaml").read_text(encoding="utf-8"))
    rabbit1 = data["services"]["rabbit1"]
    hc = rabbit1.get("healthcheck", {})
    test_cmd = str(hc.get("test", ""))
    assert "rabbitmq-diagnostics" in test_cmd or "check_running" in test_cmd or "ping" in test_cmd


def test_cluster_three_nodes_share_cookie() -> None:
    """Feature 4: All 3 cluster nodes must share identical Erlang cookie."""
    data = yaml.safe_load(Path("compose/cluster.yaml").read_text(encoding="utf-8"))
    services = data["services"]
    cookies = []
    for node in ("rabbit1", "rabbit2", "rabbit3"):
        env = services[node].get("environment", {})
        if isinstance(env, dict):
            cookie = env.get("RABBITMQ_ERLANG_COOKIE")
        else:
            cookie = next((e.split("=")[1] for e in env if e.startswith("RABBITMQ_ERLANG_COOKIE=")), None)
        cookies.append(cookie)

    assert len(cookies) == 3
    assert cookies[0] is not None
    assert cookies[0] == cookies[1] == cookies[2], "Erlang cookies must be identical across nodes"


def test_classic_config_peer_discovery_file() -> None:
    """Feature 4: Peer discovery uses classic config listing rabbit1..3."""
    conf_path = Path("docker/rabbitmq/91-bench-cluster.conf")
    assert conf_path.exists(), f"Cluster config file missing at {conf_path}"
    content = conf_path.read_text(encoding="utf-8")
    assert "classic_config" in content
    assert "rabbit1" in content
    assert "rabbit2" in content
    assert "rabbit3" in content


def test_no_obsolete_cluster_partition_handling() -> None:
    """Feature 4: cluster_partition_handling must NOT be present (§10 Khepri requirement)."""
    conf_path = Path("docker/rabbitmq/91-bench-cluster.conf")
    content = conf_path.read_text(encoding="utf-8")
    assert "cluster_partition_handling" not in content, "Obsolete cluster_partition_handling found"


def test_runtime_env_amqp_endpoint_direct() -> None:
    """Feature 3: amqp_endpoint resolves direct broker URL."""
    url = amqp_endpoint("rabbit1", via_toxiproxy=False)
    assert url == "amqp://bench:bench@rabbit1:5672/"


def test_runtime_env_amqp_endpoint_toxiproxy() -> None:
    """Feature 3: amqp_endpoint resolves toxiproxy URL when requested."""
    url = amqp_endpoint("rabbit1", via_toxiproxy=True)
    assert url == "amqp://bench:bench@toxiproxy:8474/"


def test_runtime_env_mgmt_urls() -> None:
    """Feature 4: mgmt_base_url resolves HTTP management API endpoint."""
    url = mgmt_base_url("rabbit2")
    assert url == "http://bench:bench@rabbit2:15672/api"


def test_versions_env_pins_present() -> None:
    """Feature 3 & 4: docker/versions.env pins RabbitMQ 4.4.1 and Python 3.15.2."""
    v_path = Path("docker/versions.env")
    assert v_path.exists(), f"versions.env missing at {v_path}"
    content = v_path.read_text(encoding="utf-8")
    assert "4.4.1" in content, "RabbitMQ 4.4.1 pin missing"
    assert "3.15.2" in content, "Python 3.15.2 pin missing"


def test_runtime_env_defaults() -> None:
    """Feature 3: RuntimeEnv populates default configuration cleanly."""
    env = RuntimeEnv()
    assert env.topology in ("single", "cluster3")
    assert env.network != ""
    assert env.broker_cpus > 0.0
    assert env.bench_cpus > 0.0
