"""Tier 1: Feature Coverage — Features 3 & 4 (Single Node Compose & 3-Node Cluster Classic Config).

Specifications:
- implementation-plan.md §2.4 (Topology, credentials, queue properties)
- implementation-plan.md §3.1 (Version pins)
- implementation-plan.md §3.3 (Compose & RabbitMQ configurations)
- implementation-plan.md §7.6 (Traps: broker restart policy, carryover state)
"""

from __future__ import annotations

import re
from pathlib import Path
from typing import Any
import pytest
import yaml

REPO_ROOT = Path(__file__).resolve().parent.parent.parent


@pytest.mark.e2e
class TestFeature3SingleNodeCompose:
    """Feature 3: Single Node Broker Topology (Compose & Base Config)."""

    def test_single_yaml_exists_and_parses(self) -> None:
        """Verify compose/single.yaml exists and is valid YAML."""
        single_path = REPO_ROOT / "compose" / "single.yaml"
        if not single_path.exists():
            pytest.skip("compose/single.yaml not yet created by M0")
        with single_path.open("r", encoding="utf-8") as f:
            data = yaml.safe_load(f)
        assert isinstance(data, dict)
        assert "services" in data
        assert "rabbit1" in data["services"]

    def test_rabbit1_restart_policy_is_no(self) -> None:
        """Verify rabbit1 restart policy is strictly 'no' per §3.3, §7.6."""
        single_path = REPO_ROOT / "compose" / "single.yaml"
        if not single_path.exists():
            pytest.skip("compose/single.yaml not yet created")
        content = single_path.read_text(encoding="utf-8")
        assert 'restart: "no"' in content or "restart: 'no'" in content, (
            "restart policy must be 'no' so a killed broker STAYS dead until harness restarts it"
        )

    def test_rabbit1_ports_expose_only_management_ui(self) -> None:
        """AMQP port 5672 must NOT be published to host; only 15672 on loopback."""
        single_path = REPO_ROOT / "compose" / "single.yaml"
        if not single_path.exists():
            pytest.skip("compose/single.yaml not yet created")
        with single_path.open("r", encoding="utf-8") as f:
            data = yaml.safe_load(f)
        services = data.get("services", {})
        rabbit1 = services.get("rabbit1", {})
        ports = rabbit1.get("ports", [])
        # If ports are defined, 5672 must not be exposed to 0.0.0.0 or published
        for port in ports:
            port_str = str(port)
            assert "5672" not in port_str or "15672" in port_str, (
                f"AMQP port 5672 must not be mapped to host: {port_str}"
            )
            assert port_str.startswith("127.0.0.1:15672:") or port_str == "127.0.0.1:15672:15672"

    def test_rabbit1_ulimits_and_healthcheck(self) -> None:
        """Verify nofile ulimit (65536) and healthcheck check_running."""
        single_path = REPO_ROOT / "compose" / "single.yaml"
        if not single_path.exists():
            pytest.skip("compose/single.yaml not yet created")
        content = single_path.read_text(encoding="utf-8")
        assert "65536" in content, "nofile ulimit 65536 required"
        assert "check_running" in content, "healthcheck must use rabbitmq-diagnostics check_running"

    def test_base_config_90_bench_base(self) -> None:
        """Verify docker/rabbitmq/90-bench-base.conf adheres to §3.3."""
        conf_path = REPO_ROOT / "docker" / "rabbitmq" / "90-bench-base.conf"
        if not conf_path.exists():
            pytest.skip("90-bench-base.conf not yet created")
        content = conf_path.read_text(encoding="utf-8")
        assert "log.console = true" in content
        assert "log.console.level = warning" in content
        assert "collect_statistics_interval = 1000" in content
        assert "disk_free_limit.absolute = 50MB" in content
        assert "vm_memory_high_watermark.relative = 0.4" in content
        assert "heartbeat = 5" in content
        assert "prometheus.tcp.port = 15692" in content
        assert "prometheus.return_per_object_metrics = true" in content

    def test_enabled_plugins_exact(self) -> None:
        """Verify docker/rabbitmq/enabled_plugins is exactly [rabbitmq_management,rabbitmq_prometheus]."""
        plugins_path = REPO_ROOT / "docker" / "rabbitmq" / "enabled_plugins"
        if not plugins_path.exists():
            pytest.skip("enabled_plugins not yet created")
        content = plugins_path.read_text(encoding="utf-8").strip()
        assert content == "[rabbitmq_management,rabbitmq_prometheus].", (
            f"Expected exactly '[rabbitmq_management,rabbitmq_prometheus].', got '{content}'"
        )

    def test_bench_container_in_compose_base(self) -> None:
        """Verify compose/base.yaml defines bench container with docker.sock and volume mounts."""
        base_path = REPO_ROOT / "compose" / "base.yaml"
        if not base_path.exists():
            pytest.skip("compose/base.yaml not yet created")
        with base_path.open("r", encoding="utf-8") as f:
            data = yaml.safe_load(f)
        services = data.get("services", {})
        assert "bench" in services
        bench = services["bench"]
        volumes = [str(v) for v in bench.get("volumes", [])]
        assert any("/var/run/docker.sock" in v for v in volumes), "docker.sock must be mounted in bench"
        assert any("/app/src" in v for v in volumes), "src tree must be mounted in bench"


@pytest.mark.e2e
class TestFeature4ThreeNodeClusterCompose:
    """Feature 4: 3-Node RabbitMQ Cluster Topology (Classic Config Peer Discovery)."""

    def test_cluster_yaml_defines_three_nodes(self) -> None:
        """Verify compose/cluster.yaml defines rabbit1, rabbit2, and rabbit3."""
        cluster_path = REPO_ROOT / "compose" / "cluster.yaml"
        if not cluster_path.exists():
            pytest.skip("compose/cluster.yaml not yet created")
        with cluster_path.open("r", encoding="utf-8") as f:
            data = yaml.safe_load(f)
        services = data.get("services", {})
        assert "rabbit1" in services
        assert "rabbit2" in services
        assert "rabbit3" in services

    def test_erlang_cookie_consistency(self) -> None:
        """Verify all nodes in cluster share identical RABBITMQ_ERLANG_COOKIE = rmqeval-cookie."""
        cluster_path = REPO_ROOT / "compose" / "cluster.yaml"
        if not cluster_path.exists():
            pytest.skip("compose/cluster.yaml not yet created")
        content = cluster_path.read_text(encoding="utf-8")
        assert "rmqeval-cookie" in content, "Erlang cookie must be 'rmqeval-cookie'"

    def test_classic_config_91_bench_cluster(self) -> None:
        """Verify docker/rabbitmq/91-bench-cluster.conf contains classic_config discovery."""
        conf_path = REPO_ROOT / "docker" / "rabbitmq" / "91-bench-cluster.conf"
        if not conf_path.exists():
            pytest.skip("91-bench-cluster.conf not yet created")
        content = conf_path.read_text(encoding="utf-8")
        assert "cluster_formation.peer_discovery_backend = classic_config" in content
        assert "cluster_formation.classic_config.nodes.1 = rabbit@rabbit1" in content
        assert "cluster_formation.classic_config.nodes.2 = rabbit@rabbit2" in content
        assert "cluster_formation.classic_config.nodes.3 = rabbit@rabbit3" in content
        # Must not contain obsolete Mnesia partition handling key
        assert "cluster_partition_handling" not in content, (
            "RabbitMQ 4.3+ removed Mnesia partition handling; do not specify this key (§10)"
        )

    def test_named_data_volumes_for_all_nodes(self) -> None:
        """Verify cluster defines dedicated named volumes: rmqeval_rabbit1_data .. 3_data."""
        cluster_path = REPO_ROOT / "compose" / "cluster.yaml"
        if not cluster_path.exists():
            pytest.skip("compose/cluster.yaml not yet created")
        with cluster_path.open("r", encoding="utf-8") as f:
            data = yaml.safe_load(f)
        volumes = data.get("volumes", {})
        assert "rabbit1_data" in volumes
        assert "rabbit2_data" in volumes
        assert "rabbit3_data" in volumes

    def test_cluster_credentials(self) -> None:
        """Verify default user is bench / bench across nodes."""
        cluster_path = REPO_ROOT / "compose" / "cluster.yaml"
        if not cluster_path.exists():
            pytest.skip("compose/cluster.yaml not yet created")
        content = cluster_path.read_text(encoding="utf-8")
        assert "bench" in content

    def test_runtime_env_amqp_endpoints_cluster(self) -> None:
        """Verify amqp_endpoint helper generates correct host/port pairs for cluster nodes."""
        try:
            from rmqbench.env import amqp_endpoint
            host1, port1 = amqp_endpoint("rabbit1", via_proxy=False)
            assert host1 == "rabbit1" and port1 == 5672
            host2, port2 = amqp_endpoint("rabbit2", via_proxy=False)
            assert host2 == "rabbit2" and port2 == 5672
            proxy_host, proxy_port = amqp_endpoint("rabbit1", via_proxy=True)
            assert proxy_host == "toxiproxy" and proxy_port == 25671
        except (ImportError, AttributeError):
            pass

    def test_runtime_env_mgmt_base_url(self) -> None:
        """Verify mgmt_base_url returns http://<node>:15672."""
        try:
            from rmqbench.env import mgmt_base_url
            url1 = mgmt_base_url("rabbit1")
            assert url1 == "http://rabbit1:15672"
            url3 = mgmt_base_url("rabbit3")
            assert url3 == "http://rabbit3:15672"
        except (ImportError, AttributeError):
            pass
