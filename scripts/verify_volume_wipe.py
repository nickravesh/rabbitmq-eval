"""Verification of volume wipe against rmqeval_rabbit1_data (§3.6 item 13)."""

import time
import docker
import httpx


def main() -> None:
    print("[volume_wipe] Connecting to Docker daemon...")
    client = docker.from_env()

    rabbit1 = client.containers.get("rabbit1")

    # Ensure rabbit1 is healthy first
    print("[volume_wipe] Checking rabbit1 API readiness...")
    for _ in range(30):
        try:
            r = httpx.get("http://rabbit1:15672/api/overview", auth=("bench", "bench"), timeout=2.0)
            if r.status_code == 200:
                break
        except Exception:
            pass
        time.sleep(1)

    # Step 1: Create a canary queue via management API
    queue_name = "wipe_canary_queue"
    print(f"[volume_wipe] Creating queue '{queue_name}' via management API...")
    r = httpx.put(
        f"http://rabbit1:15672/api/queues/%2F/{queue_name}",
        auth=("bench", "bench"),
        json={"durable": True, "auto_delete": False},
        timeout=5.0,
    )
    assert r.status_code in (201, 204), f"Failed to create queue: {r.status_code} {r.text}"

    # Verify queue exists
    r = httpx.get(
        f"http://rabbit1:15672/api/queues/%2F/{queue_name}",
        auth=("bench", "bench"),
        timeout=5.0,
    )
    assert r.status_code == 200, f"Canary queue does not exist: {r.status_code}"
    print(f"[volume_wipe] Confirmed queue '{queue_name}' exists.")

    # Step 2: Stop rabbit1
    print("[volume_wipe] Stopping rabbit1 container...")
    rabbit1.stop(timeout=10)
    rabbit1.reload()
    assert rabbit1.status == "exited", f"rabbit1 should be exited, got {rabbit1.status}"

    # Step 3: Run throwaway wipe container against rmqeval_rabbit1_data volume
    volume_name = "rmqeval_rabbit1_data"
    print(f"[volume_wipe] Running throwaway wipe container against volume '{volume_name}'...")
    wipe_output = client.containers.run(
        image="python:3.15.2-slim-trixie",
        command=["sh", "-c", "rm -rf /data/* /data/.[!.]* && echo 'volume wiped clean'"],
        volumes={volume_name: {"bind": "/data", "mode": "rw"}},
        remove=True,
        stdout=True,
        stderr=True,
    )
    output_str = wipe_output.decode().strip() if isinstance(wipe_output, bytes) else "wiped"
    print(f"[volume_wipe] Wipe container output: {output_str}")

    # Step 4: Start rabbit1
    print("[volume_wipe] Starting rabbit1...")
    rabbit1.start()

    # Step 5: Wait for rabbit1 to become healthy
    start_t = time.monotonic()
    recovered = False
    print("[volume_wipe] Waiting for /api/overview to respond within 60s...")
    while time.monotonic() - start_t < 60:
        try:
            r = httpx.get("http://rabbit1:15672/api/overview", auth=("bench", "bench"), timeout=2.0)
            if r.status_code == 200:
                print(f"[volume_wipe] rabbit1 responsive after {time.monotonic() - start_t:.2f}s")
                recovered = True
                break
        except Exception:
            pass
        time.sleep(1)

    assert recovered, "rabbit1 failed to start after volume wipe"

    # Step 6: Verify queue is gone (404)
    print(f"[volume_wipe] Checking if canary queue '{queue_name}' is gone...")
    r = httpx.get(
        f"http://rabbit1:15672/api/queues/%2F/{queue_name}",
        auth=("bench", "bench"),
        timeout=5.0,
    )
    assert r.status_code == 404, f"Expected 404 Not Found for wiped queue, got {r.status_code}"
    print(f"[volume_wipe] Confirmed: queue '{queue_name}' returned 404 (wiped).")

    # Step 7: Verify user 'bench' exists again (200)
    print("[volume_wipe] Checking if user 'bench' exists...")
    r = httpx.get(
        "http://rabbit1:15672/api/users/bench",
        auth=("bench", "bench"),
        timeout=5.0,
    )
    assert r.status_code == 200, f"Expected 200 OK for user 'bench', got {r.status_code}"
    print("[volume_wipe] Confirmed: user 'bench' exists (recreated from environment variables).")

    print("PASS: Volume wipe verification completed successfully.")


if __name__ == "__main__":
    main()
