import json
import os

from aiokafka import AIOKafkaProducer

from .constants import EVENTS_TOPIC

KAFKA_BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP", "kafka:9092")

producer: AIOKafkaProducer | None = None


async def init_producer():
    global producer
    producer = AIOKafkaProducer(
        bootstrap_servers=KAFKA_BOOTSTRAP,
        value_serializer=lambda v: json.dumps(v).encode(),
        key_serializer=lambda k: k.encode(),
    )
    await producer.start()


async def close_producer():
    if producer:
        await producer.stop()


async def publish_event(order_id: str, from_status: str | None, to_status: str, detail: str):
    await producer.send_and_wait(
        EVENTS_TOPIC,
        {"orderId": order_id, "fromStatus": from_status, "toStatus": to_status, "detail": detail},
        key=order_id,
    )
