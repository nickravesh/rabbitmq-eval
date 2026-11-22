"""Toxiproxy client for simulated network latency, bandwidth limits, and packet drops."""

from __future__ import annotations

from typing import Any
import httpx


class ToxiproxyClient:
    """Interacts with Toxiproxy daemon HTTP API (default http://toxiproxy:8474)."""

    def __init__(self, base_url: str = "http://toxiproxy:8474") -> None:
        self.base_url = base_url.rstrip("/")

    def ensure_proxies(self, nodes: list[str]) -> None:
        """Ensure upstream proxies exist for given broker nodes."""
        port_map = {"rabbit1": 25671, "rabbit2": 25672, "rabbit3": 25673}
        for node in nodes:
            port = port_map.get(node, 25671)
            payload = {
                "name": node,
                "listen": f"0.0.0.0:{port}",
                "upstream": f"{node}:5672",
            }
            try:
                httpx.post(f"{self.base_url}/proxies", json=payload, timeout=2.0)
            except Exception:
                pass

    def add_toxic(
        self,
        proxy: str,
        name: str,
        type: str,
        stream: str = "both",
        attributes: dict[str, Any] | None = None,
        toxicity: float = 1.0,
    ) -> dict[str, Any]:
        """Inject toxic (latency, bandwidth, slicer, timeout) into proxy."""
        payload = {
            "name": name,
            "type": type,
            "stream": stream,
            "toxicity": toxicity,
            "attributes": attributes or {},
        }
        try:
            resp = httpx.post(f"{self.base_url}/proxies/{proxy}/toxics", json=payload, timeout=2.0)
            return resp.json() if resp.status_code in (200, 201) else {}
        except Exception:
            return {}

    def remove_toxic(self, proxy: str, name: str) -> None:
        """Remove previously added toxic from proxy."""
        try:
            httpx.delete(f"{self.base_url}/proxies/{proxy}/toxics/{name}", timeout=2.0)
        except Exception:
            pass

    def reset(self) -> None:
        """Reset all toxics on all proxies."""
        try:
            httpx.post(f"{self.base_url}/reset", timeout=2.0)
        except Exception:
            pass
