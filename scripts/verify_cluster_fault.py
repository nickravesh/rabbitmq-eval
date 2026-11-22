"""Verification of cluster fault primitives and Raft failover (§3.6 item 16)."""

import time
import docker
import httpx


def main() -> None:
    queue_name = "canary_quorum_q"
    print("[cluster_fault] Connecting to Docker daemon...")
    client = docker.from_env()

    rabbit3 = client.containers.get("rabbit3")
    print("[cluster_fault] Killing rabbit3 via Docker SDK...")
    rabbit3.kill()

    # Poll API on rabbit1 for leader change within 15 seconds
    print(f"[cluster_fault] Polling rabbit1 API for leader change on queue '{queue_name}' (max 15s)...")
    start_t = time.monotonic()
    leader_changed = False
    new_leader = None

    while time.monotonic() - start_t < 15.0:
        try:
            r = httpx.get(
                f"http://rabbit1:15672/api/queues/%2F/{queue_name}",
                auth=("bench", "bench"),
                timeout=2.0,
            )
            if r.status_code == 200:
                data = r.json()
                leader = data.get("leader")
                if leader and leader != "rabbit@rabbit3":
                    new_leader = leader
                    leader_changed = True
                    elapsed = time.monotonic() - start_t
                    print(f"[cluster_fault] Leader changed to '{new_leader}' in {elapsed:.2f}s!")
                    break
        except Exception as e:
            print(f"[cluster_fault] API poll error: {e}")
        time.sleep(0.5)

    assert leader_changed, f"Leader did not change from rabbit@rabbit3 within 15s (last leader: {new_leader})"

    # Restart rabbit3 and verify it rejoins the cluster (3 running nodes within 90s)
    print("[cluster_fault] Starting rabbit3...")
    rabbit3.start()

    print("[cluster_fault] Polling rabbit1 /api/nodes until 3 nodes are running (max 90s)...")
    rejoin_start = time.monotonic()
    all_rejoined = False

    while time.monotonic() - rejoin_start < 90.0:
        try:
            r = httpx.get("http://rabbit1:15672/api/nodes", auth=("bench", "bench"), timeout=2.0)
            if r.status_code == 200:
                nodes = r.json()
                running_nodes = [n["name"] for n in nodes if n.get("running") is True]
                if len(running_nodes) == 3:
                    elapsed = time.monotonic() - rejoin_start
                    print(f"[cluster_fault] All 3 nodes running ({running_nodes}) after {elapsed:.2f}s!")
                    all_rejoined = True
                    break
                else:
                    print(f"[cluster_fault] Currently running nodes ({len(running_nodes)}/3): {running_nodes}")
        except Exception as e:
            print(f"[cluster_fault] Node poll error: {e}")
        time.sleep(2.0)

    assert all_rejoined, "rabbit3 failed to rejoin cluster with 3 running nodes within 90s"
    print("PASS: Cluster fault primitive and failover verified successfully.")


if __name__ == "__main__":
    main()
