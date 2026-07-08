import os

from shared_runtime.kafka_json_producer import KafkaJsonProducer

KAFKA_BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP", "kafka:9092")

producer = KafkaJsonProducer(KAFKA_BOOTSTRAP)


async def init_producer():
    await producer.start()


async def close_producer():
    await producer.stop()


def producer_is_ready() -> bool:
    return producer.is_ready()


async def send_message(topic: str, key: str, payload: dict):
    await producer.send(topic, key, payload)
