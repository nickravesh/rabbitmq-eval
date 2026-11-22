"""Verification of fault primitives from bench container using Docker SDK (§3.6 item 12)."""

import time
import docker
import httpx


def main() -> None:
    print("[fault_test] Connecting to Docker daemon via /var/run/docker.sock...")
    client = docker.from_env()

    rabbit1 = client.containers.get("rabbit1")
    print(f"[fault_test] Found container {rabbit1.name} (id: {rabbit1.short_id}, status: {rabbit1.status})")

    print("[fault_test] Killing rabbit1 via Docker SDK...")
    rabbit1.kill()
    time.sleep(2)

    # Check it stays down
    rabbit1.reload()
    print(f"[fault_test] Status 2s after kill: {rabbit1.status}")
    assert rabbit1.status == "exited", f"rabbit1 should be exited, got {rabbit1.status}"

    time.sleep(2)
    rabbit1.reload()
    print(f"[fault_test] Status 4s after kill: {rabbit1.status}")
    assert rabbit1.status == "exited", "rabbit1 restarted spontaneously (restart policy violation)!"
    print("[fault_test] Confirmed: rabbit1 remained stopped (restart policy 'no' verified).")

    print("[fault_test] Starting rabbit1...")
    rabbit1.start()

    start_t = time.monotonic()
    recovered = False
    print("[fault_test] Waiting for /api/overview to respond within 60s...")
    while time.monotonic() - start_t < 60:
        try:
            r = httpx.get("http://rabbit1:15672/api/overview", auth=("bench", "bench"), timeout=2.0)
            if r.status_code == 200:
                elapsed = time.monotonic() - start_t
                print(f"[fault_test] rabbit1 /api/overview answered in {elapsed:.2f}s")
                recovered = True
                break
        except Exception:
            pass
        time.sleep(1)

    assert recovered, "rabbit1 failed to respond to /api/overview within 60s"
    print("PASS: Fault primitive verification completed successfully.")


if __name__ == "__main__":
    main()
