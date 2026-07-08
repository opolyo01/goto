import asyncio
import json
import os
import uuid

from aiokafka import AIOKafkaConsumer
from shared_runtime.kafka_json_producer import KafkaJsonProducer

from .constants import EVENTS_TOPIC, ORDERS_TOPIC

KAFKA_BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP", "kafka:9092")

producer = KafkaJsonProducer(KAFKA_BOOTSTRAP)


class Broadcaster:
    """Fans out Kafka `pipeline.events` messages (and periodic stats
    snapshots) to every SSE connection this API instance is holding open."""

    def __init__(self):
        self._subscribers: set[asyncio.Queue] = set()

    def subscribe(self) -> asyncio.Queue:
        q: asyncio.Queue = asyncio.Queue(maxsize=200)
        self._subscribers.add(q)
        return q

    def unsubscribe(self, q: asyncio.Queue):
        self._subscribers.discard(q)

    async def publish(self, event_type: str, data):
        for q in list(self._subscribers):
            try:
                q.put_nowait((event_type, data))
            except asyncio.QueueFull:
                pass


broadcaster = Broadcaster()


async def init_producer():
    await producer.start()


async def close_producer():
    await producer.stop()


def producer_is_ready() -> bool:
    return producer.is_ready()


async def send_message(topic: str, key: str, payload: dict):
    await producer.send(topic, key, payload)


async def enqueue_order_job(order_id: str, thread_id: str | None = None):
    await send_message(ORDERS_TOPIC, order_id, {"order_id": order_id, "thread_id": thread_id or order_id})


async def consume_events_forever():
    """Each API replica runs its own ephemeral consumer group so it sees
    every event on the topic regardless of what other replicas or the
    pipeline workers are doing -- fan-out, not competing consumption."""
    consumer = AIOKafkaConsumer(
        EVENTS_TOPIC,
        bootstrap_servers=KAFKA_BOOTSTRAP,
        group_id=f"api-sse-{uuid.uuid4()}",
        value_deserializer=lambda v: json.loads(v.decode()),
        auto_offset_reset="latest",
    )
    await consumer.start()
    try:
        async for msg in consumer:
            await broadcaster.publish("order-event", msg.value)
    finally:
        await consumer.stop()
