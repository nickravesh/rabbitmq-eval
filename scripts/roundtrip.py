"""Roundtrip verification probe for RabbitMQ publisher confirms and consumption."""

import asyncio
import aio_pika


async def main() -> None:
    print("[roundtrip] Connecting to amqp://bench:bench@rabbit1:5672/...")
    conn = await aio_pika.connect("amqp://bench:bench@rabbit1:5672/")
    async with conn:
        ch = await conn.channel(publisher_confirms=True)
        q = await ch.declare_queue("test_roundtrip", durable=True, auto_delete=True)
        print("[roundtrip] Publishing message with confirms...")
        conf = await ch.default_exchange.publish(
            aio_pika.Message(body=b"roundtrip_probe"),
            routing_key="test_roundtrip",
        )
        assert conf is not None, "Publisher confirmation failed"
        print("[roundtrip] Message confirmed by broker. Fetching message...")
        msg = await q.get(timeout=5)
        assert msg is not None, "No message received"
        assert msg.body == b"roundtrip_probe", f"Payload mismatch: {msg.body}"
        await msg.ack()
        print("Round trip successful: published with confirm, consumed, and acked.")


if __name__ == "__main__":
    asyncio.run(main())
