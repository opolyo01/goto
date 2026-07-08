import asyncio
import json
import os

from aiokafka import AIOKafkaConsumer
from langgraph.checkpoint.postgres.aio import AsyncPostgresSaver

from . import db
from .constants import CONSUMER_GROUP, MAX_ATTEMPTS, ORDERS_TOPIC, TERMINAL_STAGES
from .graph import build_graph
from .kafka_io import close_producer, init_producer

KAFKA_BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP", "kafka:19092")
DATABASE_URL = os.environ.get("DATABASE_URL", "postgresql://postgres:postgres@localhost:5432/orders")
WORKER_ID = os.environ.get("HOSTNAME", "worker")

# Each order's graph run is mostly waiting on network I/O (downstream HTTP
# calls, Postgres round-trips), so one worker process can have many orders
# in flight at once. Bounded by a semaphore so a burst doesn't open
# thousands of simultaneous connections to the sims/DB.
WORKER_CONCURRENCY = int(os.environ.get("WORKER_CONCURRENCY", "30"))
BATCH_SIZE = int(os.environ.get("BATCH_SIZE", "100"))


async def run_order(compiled_graph, order_id: str, thread_id: str):
    order = await db.get_order(order_id)
    if not order:
        print(f"[{WORKER_ID}] unknown order {order_id}, skipping")
        return

    if order["status"] in TERMINAL_STAGES:
        return  # stale redelivery of a message for an order already finished

    if order["attempt_count"] >= MAX_ATTEMPTS:
        await db.mark_failed(
            order_id, f"gave up after {order['attempt_count']} attempts: {order['last_error']}", WORKER_ID
        )
        return

    config = {"configurable": {"thread_id": thread_id}}
    try:
        existing_state = await compiled_graph.aget_state(config)
        if existing_state and existing_state.values:
            # A checkpoint already exists for this thread (either a prior
            # partial run, or the same message being redelivered after a
            # crash) -- resume exactly where it left off instead of
            # restarting the whole order from PLACED.
            await compiled_graph.ainvoke(None, config=config)
        else:
            initial: dict = {
                "order_id": order_id,
                "customer_id": order["customer_id"],
                "restaurant_id": order["restaurant_id"],
                "courier_id": order["courier_id"],
                "status": order["status"],
            }
            await compiled_graph.ainvoke(initial, config=config)
    except Exception as exc:
        print(f"[{WORKER_ID}] order {order_id} graph run failed: {exc}")
        await db.mark_failed(order_id, str(exc), WORKER_ID)


async def process_one(sem: asyncio.Semaphore, compiled_graph, order_id: str, thread_id: str):
    async with sem:
        try:
            await run_order(compiled_graph, order_id, thread_id)
        except Exception as exc:
            print(f"[{WORKER_ID}] unhandled error processing {order_id}: {exc}")


async def main():
    await db.init_pool()
    await init_producer()
    sem = asyncio.Semaphore(WORKER_CONCURRENCY)

    async with AsyncPostgresSaver.from_conn_string(DATABASE_URL) as checkpointer:
        await checkpointer.setup()
        compiled = build_graph().compile(checkpointer=checkpointer)

        consumer = AIOKafkaConsumer(
            ORDERS_TOPIC,
            bootstrap_servers=KAFKA_BOOTSTRAP,
            group_id=CONSUMER_GROUP,
            enable_auto_commit=False,
            value_deserializer=lambda v: json.loads(v.decode()),
            auto_offset_reset="earliest",
        )
        await consumer.start()
        print(f"[{WORKER_ID}] worker started, consuming '{ORDERS_TOPIC}' as group '{CONSUMER_GROUP}' (concurrency={WORKER_CONCURRENCY})")
        try:
            while True:
                # getmany() pulls a batch across this consumer's assigned
                # partitions; every message in the batch is processed
                # concurrently (bounded by `sem`) and the whole batch is
                # committed together once it's fully done. If the process
                # dies mid-batch, nothing in it was committed, so Kafka
                # redelivers the entire batch -- each order resumes from
                # its own last LangGraph checkpoint rather than restarting.
                batches = await consumer.getmany(timeout_ms=2000, max_records=BATCH_SIZE)
                if not batches:
                    continue
                tasks = []
                for messages in batches.values():
                    for msg in messages:
                        payload = msg.value
                        order_id = payload.get("order_id")
                        thread_id = payload.get("thread_id") or order_id
                        tasks.append(process_one(sem, compiled, order_id, thread_id))
                if tasks:
                    await asyncio.gather(*tasks)
                await consumer.commit()
        finally:
            await consumer.stop()
            await close_producer()


if __name__ == "__main__":
    asyncio.run(main())
