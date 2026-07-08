import json

from aiokafka import AIOKafkaProducer


class KafkaJsonProducer:
    def __init__(self, bootstrap_servers: str):
        self._bootstrap_servers = bootstrap_servers
        self._producer: AIOKafkaProducer | None = None

    async def start(self):
        self._producer = AIOKafkaProducer(
            bootstrap_servers=self._bootstrap_servers,
            value_serializer=lambda v: json.dumps(v).encode(),
            key_serializer=lambda k: k.encode(),
        )
        await self._producer.start()

    async def stop(self):
        if self._producer:
            await self._producer.stop()
            self._producer = None

    def is_ready(self) -> bool:
        return self._producer is not None

    async def send(self, topic: str, key: str, payload: dict):
        if self._producer is None:
            raise RuntimeError("Kafka producer is not initialized")
        await self._producer.send_and_wait(topic, payload, key=key)
