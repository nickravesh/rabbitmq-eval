"""Verification of quorum queue declaration on rabbit3 (§3.6 item 15)."""

import asyncio
import aio_pika
import httpx


async def main() -> None:
    queue_name = "canary_quorum_q"
    print(f"[verify_quorum] Connecting to rabbit3:5672 to declare '{queue_name}'...")
    conn = await aio_pika.connect("amqp://bench:bench@rabbit3:5672/")
    async with conn:
        ch = await conn.channel()
        q = await ch.declare_queue(
            queue_name,
            durable=True,
            arguments={
                "x-queue-type": "quorum",
                "x-queue-leader-locator": "client-local",
                "x-quorum-initial-group-size": 3,
            },
        )
        print(f"[verify_quorum] Declared queue '{queue_name}'.")

    # Verify queue topology from rabbit1 management API
    api_url = f"http://rabbit1:15672/api/queues/%2F/{queue_name}"
    print(f"[verify_quorum] Querying {api_url}...")
    async with httpx.AsyncClient(auth=("bench", "bench"), timeout=5.0) as client:
        resp = await client.get(api_url)
        assert resp.status_code == 200, f"API query failed: {resp.status_code} {resp.text}"
        data = resp.json()

    q_type = data.get("type")
    leader = data.get("leader")
    members = data.get("members", [])

    print(f"  type:    {q_type}")
    print(f"  leader:  {leader}")
    print(f"  members: {members}")

    assert q_type == "quorum", f"Expected type 'quorum', got '{q_type}'"
    assert leader == "rabbit@rabbit3", f"Expected leader 'rabbit@rabbit3', got '{leader}'"
    assert len(members) == 3, f"Expected 3 members, got {len(members)}: {members}"
    expected_nodes = {"rabbit@rabbit1", "rabbit@rabbit2", "rabbit@rabbit3"}
    assert set(members) == expected_nodes, f"Expected members {expected_nodes}, got {set(members)}"

    print("PASS: Quorum queue verified with leader rabbit@rabbit3 and 3 cluster members.")


if __name__ == "__main__":
    asyncio.run(main())
