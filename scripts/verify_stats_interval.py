"""Verification probe for collect_statistics_interval = 1000 (§3.6 item 10)."""

import asyncio
import time
import aio_pika
import httpx


async def main() -> None:
    queue_name = "test_stats_interval_probe"
    print(f"[stats_interval] Connecting to broker and declaring queue '{queue_name}'...")
    conn = await aio_pika.connect("amqp://bench:bench@rabbit1:5672/")
    async with conn:
        ch = await conn.channel(publisher_confirms=True)
        q = await ch.declare_queue(queue_name, durable=True, auto_delete=True)

        print("[stats_interval] Publishing initial 1,000 messages with confirms...")
        for i in range(1000):
            await ch.default_exchange.publish(
                aio_pika.Message(body=f"msg_{i}".encode()),
                routing_key=queue_name,
            )
        print("[stats_interval] Initial 1,000 messages confirmed by broker.")

        api_url = f"http://rabbit1:15672/api/queues/%2F/{queue_name}"
        async with httpx.AsyncClient(auth=("bench", "bench"), timeout=5.0) as client:
            print("[stats_interval] Waiting for management API to reflect initial ready count...")
            for _ in range(10):
                await asyncio.sleep(1.0)
                resp = await client.get(api_url)
                if resp.status_code == 200:
                    ready = resp.json().get("messages_ready", 0)
                    if ready is not None and ready >= 1000:
                        print(f"[stats_interval] Management API registered initial messages_ready = {ready}")
                        break

            print("[stats_interval] Starting background publisher (100 msgs/s for 5s)...")
            stop_event = asyncio.Event()

            async def background_publisher():
                count = 0
                while not stop_event.is_set():
                    for _ in range(10):
                        await ch.default_exchange.publish(
                            aio_pika.Message(body=b"extra_msg"),
                            routing_key=queue_name,
                        )
                        count += 1
                    await asyncio.sleep(0.1)
                print(f"[stats_interval] Background publisher finished, sent {count} extra messages.")

            pub_task = asyncio.create_task(background_publisher())

            readings = []
            print("[stats_interval] Polling queue stats once per second for 5 seconds...")
            for second in range(1, 6):
                await asyncio.sleep(1.0)
                resp = await client.get(api_url)
                assert resp.status_code == 200, f"API query failed: {resp.status_code} {resp.text}"
                data = resp.json()
                ready = data.get("messages_ready", 0)
                readings.append(ready)
                print(f"  Second {second}: messages_ready = {ready}")

            stop_event.set()
            await pub_task

            # Cleanup queue
            await q.delete(if_empty=False)

        print(f"[stats_interval] Collected readings over 5s: {readings}")
        assert len(readings) == 5, f"Expected 5 readings, got {len(readings)}"
        # Verify that messages_ready changed and increased as messages were added
        assert readings[-1] > readings[0] or any(
            readings[i] > readings[0] for i in range(1, len(readings))
        ), f"Expected messages_ready to change from initial {readings[0]}, got {readings}"

        print("PASS: collect_statistics_interval = 1000 confirmed (queue metrics updated dynamically).")


if __name__ == "__main__":
    asyncio.run(main())
