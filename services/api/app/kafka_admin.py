"""Best-effort Kafka introspection for the ops dashboard: how many worker
replicas are actively in the consumer group, and how far behind the
`orders.incoming` topic they are (consumer lag). This is exactly the signal
a Kafka-based pipeline should surface during a burst -- lag climbing means
the dinner rush is outrunning the worker pool.

Every function here is defensive: any Kafka client quirk falls back to a
zeroed-out result rather than breaking the /metrics endpoint.
"""

import os

from aiokafka import AIOKafkaConsumer, TopicPartition
from aiokafka.admin import AIOKafkaAdminClient

from .constants import CONSUMER_GROUP, ORDERS_TOPIC

KAFKA_BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP", "kafka:19092")


async def worker_pool_status() -> dict:
    lag = 0
    partitions = 0
    active_workers = 0

    try:
        admin = AIOKafkaAdminClient(bootstrap_servers=KAFKA_BOOTSTRAP)
        await admin.start()
        try:
            topic_info = (await admin.describe_topics([ORDERS_TOPIC]))[0]
            partition_ids = [p["partition"] for p in topic_info["partitions"]]
            committed = await admin.list_consumer_group_offsets(CONSUMER_GROUP)

            # describe_consumer_groups returns one raw protocol response per
            # broker queried; each response has a `.groups` list of
            # (error_code, group, state, protocol_type, protocol, members)
            # tuples -- index-based access since these aren't namedtuples.
            for resp in await admin.describe_consumer_groups([CONSUMER_GROUP]):
                for grp in resp.groups:
                    if grp[1] == CONSUMER_GROUP:
                        active_workers = len(grp[5])
        finally:
            await admin.close()

        if partition_ids:
            tps = [TopicPartition(ORDERS_TOPIC, p) for p in partition_ids]
            consumer = AIOKafkaConsumer(bootstrap_servers=KAFKA_BOOTSTRAP)
            await consumer.start()
            try:
                end_offsets = await consumer.end_offsets(tps)
            finally:
                await consumer.stop()

            partitions = len(tps)
            for tp in tps:
                committed_offset = committed.get(tp)
                committed_offset = committed_offset.offset if committed_offset else 0
                lag += max(end_offsets.get(tp, 0) - committed_offset, 0)
    except Exception:
        pass

    return {"lag": lag, "partitions": partitions, "activeWorkers": active_workers}
