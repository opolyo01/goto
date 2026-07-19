import asyncio
import json
import os
import time
from dataclasses import dataclass
from functools import partial
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import braintrust
from aiokafka import AIOKafkaConsumer
from langgraph.checkpoint.postgres.aio import AsyncPostgresSaver
from shared_runtime.runtime_support import ServiceRuntimeState, run_outbox_publisher_forever, seconds_since

from . import ai_diagnosis, db
from .constants import CONSUMER_GROUP, MAX_ATTEMPTS, ORDERS_TOPIC, TERMINAL_STAGES
from .graph import build_graph
from .kafka_io import close_producer, init_producer, producer_is_ready, send_message

KAFKA_BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP", "kafka:19092")
DATABASE_URL = os.environ.get("DATABASE_URL", "postgresql://postgres:postgres@localhost:5432/orders")
WORKER_ID = os.environ.get("HOSTNAME", "worker")
WORKER_HEALTH_PORT = int(os.environ.get("WORKER_HEALTH_PORT", "4004"))

# Each order's graph run is mostly waiting on network I/O (downstream HTTP
# calls, Postgres round-trips), so one worker process can have many orders
# in flight at once. Bounded by a semaphore so a burst doesn't open
# thousands of simultaneous connections to the sims/DB.
WORKER_CONCURRENCY = int(os.environ.get("WORKER_CONCURRENCY", "30"))
BATCH_SIZE = int(os.environ.get("BATCH_SIZE", "100"))


@dataclass
class RuntimeState(ServiceRuntimeState):
    graph_ready: bool = False
    last_consumer_poll_at: float | None = None
    last_processing_error: str | None = None


runtime = RuntimeState()


@braintrust.traced(name="load_failure_context", type="tool")
async def load_failure_context(order_id: str):
    return await db.get_failure_context(order_id)


@braintrust.traced(name="persist_failure_diagnosis", type="tool")
async def persist_failure_diagnosis(
    order_id: str,
    order_version: int,
    diagnosis: ai_diagnosis.FailureDiagnosis,
):
    return await db.persist_failure_diagnosis(
        order_id,
        order_version,
        ai_diagnosis.MODEL,
        ai_diagnosis.PROMPT_VERSION,
        diagnosis.model_dump(mode="json"),
    )


async def diagnose_failed_order(failed_order: dict | None):
    """Add advisory AI interpretation after FAILED is durably persisted.

    Diagnosis is deliberately fail-open: model availability must never change
    the order's source-of-truth status or prevent Kafka progress.
    """

    if not failed_order or not ai_diagnosis.is_enabled():
        return

    ai_diagnosis.configure_tracing()
    await diagnose_failed_order_traced(failed_order)


@braintrust.traced(name="diagnose_failed_order")
async def diagnose_failed_order_traced(failed_order: dict):
    order_id = str(failed_order["id"])
    braintrust.current_span().log(
        metadata={
            "service": "worker",
            "feature": "failed-order-diagnosis",
            "order_id": order_id,
            "order_version": failed_order["version"],
            "model": ai_diagnosis.MODEL,
            "prompt_version": ai_diagnosis.PROMPT_VERSION,
        },
        tags=["failed-order", "ai-diagnosis"],
    )
    try:
        context = await load_failure_context(order_id)
        if not context:
            return
        diagnosis = await ai_diagnosis.diagnose_failure(context)
        if diagnosis is None:
            return
        await persist_failure_diagnosis(
            order_id,
            failed_order["version"],
            diagnosis,
        )
        print(f"[{WORKER_ID}] AI diagnosis stored for failed order {order_id}")
    except Exception as exc:
        print(f"[{WORKER_ID}] AI diagnosis failed for order {order_id}: {exc}")


def worker_health_payload() -> tuple[int, dict]:
    task_status = runtime.task_status()
    consumer_fresh = runtime.last_consumer_poll_at is not None and seconds_since(runtime.last_consumer_poll_at) <= 15
    outbox_fresh = runtime.last_outbox_sweep_at is not None and seconds_since(runtime.last_outbox_sweep_at) <= 15
    healthy = (
        runtime.producer_ready
        and runtime.graph_ready
        and all(task_status.values())
        and consumer_fresh
        and outbox_fresh
        and runtime.last_outbox_error is None
    )
    payload = {
        "status": "ok" if healthy else "degraded",
        "service": "worker",
        "workerId": WORKER_ID,
        "graphReady": runtime.graph_ready,
        "kafkaReady": runtime.producer_ready,
        "lastConsumerPollSecondsAgo": seconds_since(runtime.last_consumer_poll_at),
        "lastOutboxPublishSecondsAgo": seconds_since(runtime.last_outbox_publish_at),
        "lastOutboxError": runtime.last_outbox_error,
        "lastProcessingError": runtime.last_processing_error,
        "tasks": task_status,
    }
    return (200 if healthy else 503), payload


def start_health_server() -> ThreadingHTTPServer:
    class Handler(BaseHTTPRequestHandler):
        def do_GET(self):
            if self.path != "/health":
                self.send_response(404)
                self.end_headers()
                return
            status_code, payload = worker_health_payload()
            body = json.dumps(payload).encode()
            self.send_response(status_code)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def log_message(self, _format, *_args):
            return

    server = ThreadingHTTPServer(("0.0.0.0", WORKER_HEALTH_PORT), Handler)
    asyncio.get_running_loop().run_in_executor(None, server.serve_forever)
    return server


async def run_order(compiled_graph, order_id: str, thread_id: str):
    order = await db.get_order(order_id)
    if not order:
        print(f"[{WORKER_ID}] unknown order {order_id}, skipping")
        return

    if order["status"] in TERMINAL_STAGES:
        return  # stale redelivery of a message for an order already finished

    if order["attempt_count"] >= MAX_ATTEMPTS:
        failed_order = await db.mark_failed(
            order_id, f"gave up after {order['attempt_count']} attempts: {order['last_error']}", WORKER_ID
        )
        await diagnose_failed_order(failed_order)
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
        runtime.last_processing_error = str(exc)
        print(f"[{WORKER_ID}] order {order_id} graph run failed: {exc}")
        failed_order = await db.mark_failed(order_id, str(exc), WORKER_ID)
        await diagnose_failed_order(failed_order)


async def process_one(sem: asyncio.Semaphore, compiled_graph, order_id: str, thread_id: str):
    async with sem:
        try:
            await run_order(compiled_graph, order_id, thread_id)
        except Exception as exc:
            runtime.last_processing_error = str(exc)
            print(f"[{WORKER_ID}] unhandled error processing {order_id}: {exc}")


async def main():
    health_server: ThreadingHTTPServer | None = None
    consumer: AIOKafkaConsumer | None = None
    outbox_task: asyncio.Task | None = None
    await db.init_pool()
    await init_producer()
    runtime.producer_ready = producer_is_ready()
    sem = asyncio.Semaphore(WORKER_CONCURRENCY)
    runtime.register("consumer_loop", asyncio.current_task())
    publish_batch = partial(db.publish_outbox_batch, send_message, 100)

    try:
        async with AsyncPostgresSaver.from_conn_string(DATABASE_URL) as checkpointer:
            await checkpointer.setup()
            compiled = build_graph().compile(checkpointer=checkpointer)
            runtime.graph_ready = True

            health_server = start_health_server()
            outbox_task = asyncio.create_task(
                run_outbox_publisher_forever(runtime, publish_batch, f"[{WORKER_ID}] outbox publish error")
            )
            runtime.register("outbox_publisher", outbox_task)

            consumer = AIOKafkaConsumer(
                ORDERS_TOPIC,
                bootstrap_servers=KAFKA_BOOTSTRAP,
                group_id=CONSUMER_GROUP,
                enable_auto_commit=False,
                value_deserializer=lambda v: json.loads(v.decode()),
                auto_offset_reset="earliest",
            )
            await consumer.start()
            runtime.last_consumer_poll_at = time.monotonic()
            print(
                f"[{WORKER_ID}] worker started, consuming '{ORDERS_TOPIC}' as group '{CONSUMER_GROUP}' "
                f"(concurrency={WORKER_CONCURRENCY})"
            )
            while True:
                # getmany() pulls a batch across this consumer's assigned
                # partitions; every message in the batch is processed
                # concurrently (bounded by `sem`) and the whole batch is
                # committed together once it's fully done. If the process
                # dies mid-batch, nothing in it was committed, so Kafka
                # redelivers the entire batch -- each order resumes from
                # its own last LangGraph checkpoint rather than restarting.
                batches = await consumer.getmany(timeout_ms=2000, max_records=BATCH_SIZE)
                runtime.last_consumer_poll_at = time.monotonic()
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
        if outbox_task:
            outbox_task.cancel()
        if consumer:
            await consumer.stop()
        if health_server:
            health_server.shutdown()
            health_server.server_close()
        await close_producer()
        await db.close_pool()


if __name__ == "__main__":
    asyncio.run(main())
