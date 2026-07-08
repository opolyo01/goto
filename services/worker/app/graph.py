import os

from langgraph.graph import END, START, StateGraph
from langgraph.types import RetryPolicy

from . import db, downstream, effects
from .constants import CANCELLABLE_STAGES
from .state import OrderState

WORKER_ID = os.environ.get("HOSTNAME", "worker")

# Bounded exponential backoff against the flaky downstream sims, applied by
# LangGraph automatically around each node. This is what turns "restaurant
# service returns 500" into "quietly retried a few times before we give up"
# without any hand-rolled retry loop in the node bodies.
RETRY_POLICY = RetryPolicy(max_attempts=6, initial_interval=0.5, backoff_factor=2.0, max_interval=10.0, jitter=True)


def _router(current_stage: str, next_node: str):
    """Built before entering `next_node`: if the order is still in a
    cancellable stage and ops/customer asked to cancel, divert to the
    `cancelled` terminal node instead of continuing the happy path."""

    async def _route(state: OrderState):
        if current_stage in CANCELLABLE_STAGES and await db.is_cancel_requested(state["order_id"]):
            return "cancelled"
        return next_node

    return _route


async def confirm_node(state: OrderState) -> dict:
    key = f"{state['order_id']}:PLACED->CONFIRMED"
    try:
        await downstream.restaurant_confirm(state["order_id"], state["restaurant_id"], key)
    except Exception as exc:
        await effects.record_attempt_failure(state["order_id"], "PLACED", str(exc), WORKER_ID)
        raise
    await effects.advance(state["order_id"], "PLACED", "CONFIRMED", "restaurant confirmed the order", WORKER_ID)
    return {"status": "CONFIRMED"}


async def prepare_node(state: OrderState) -> dict:
    key = f"{state['order_id']}:CONFIRMED->PREPARING"
    try:
        await downstream.restaurant_prepare(state["order_id"], state["restaurant_id"], key)
    except Exception as exc:
        await effects.record_attempt_failure(state["order_id"], "CONFIRMED", str(exc), WORKER_ID)
        raise
    await effects.advance(state["order_id"], "CONFIRMED", "PREPARING", "kitchen started preparing the order", WORKER_ID)
    return {"status": "PREPARING"}


async def ready_node(state: OrderState) -> dict:
    key = f"{state['order_id']}:PREPARING->READY"
    try:
        await downstream.restaurant_ready(state["order_id"], state["restaurant_id"], key)
    except Exception as exc:
        await effects.record_attempt_failure(state["order_id"], "PREPARING", str(exc), WORKER_ID)
        raise
    await effects.advance(state["order_id"], "PREPARING", "READY", "food is ready for pickup", WORKER_ID)
    return {"status": "READY"}


async def assign_node(state: OrderState) -> dict:
    key = f"{state['order_id']}:READY->OUT_FOR_DELIVERY"
    try:
        result = await downstream.courier_assign(state["order_id"], key)
    except Exception as exc:
        await effects.record_attempt_failure(state["order_id"], "READY", str(exc), WORKER_ID)
        raise
    courier_id = result.get("courierId")
    extra = {"courier_id": courier_id} if courier_id else None
    await effects.advance(state["order_id"], "READY", "OUT_FOR_DELIVERY", "courier assigned and en route to pickup", WORKER_ID, extra)
    return {"status": "OUT_FOR_DELIVERY", "courier_id": courier_id}


async def deliver_node(state: OrderState) -> dict:
    key = f"{state['order_id']}:OUT_FOR_DELIVERY->DELIVERED"
    try:
        await downstream.courier_deliver(state["order_id"], state.get("courier_id"), key)
    except Exception as exc:
        await effects.record_attempt_failure(state["order_id"], "OUT_FOR_DELIVERY", str(exc), WORKER_ID)
        raise
    await effects.advance(state["order_id"], "OUT_FOR_DELIVERY", "DELIVERED", "delivered to customer", WORKER_ID)
    return {"status": "DELIVERED"}


async def cancelled_node(state: OrderState) -> dict:
    order = await db.get_order(state["order_id"])
    from_status = order["status"] if order else state.get("status", "PLACED")
    await effects.advance(state["order_id"], from_status, "CANCELLED", "cancelled by customer/ops request", WORKER_ID)
    return {"status": "CANCELLED"}


def build_graph() -> StateGraph:
    graph = StateGraph(OrderState)

    graph.add_node("confirm", confirm_node, retry_policy=RETRY_POLICY)
    graph.add_node("prepare", prepare_node, retry_policy=RETRY_POLICY)
    graph.add_node("ready", ready_node, retry_policy=RETRY_POLICY)
    graph.add_node("assign", assign_node, retry_policy=RETRY_POLICY)
    graph.add_node("deliver", deliver_node, retry_policy=RETRY_POLICY)
    graph.add_node("cancelled", cancelled_node)

    graph.add_conditional_edges(START, _router("PLACED", "confirm"), {"confirm": "confirm", "cancelled": "cancelled"})
    graph.add_conditional_edges("confirm", _router("CONFIRMED", "prepare"), {"prepare": "prepare", "cancelled": "cancelled"})
    graph.add_conditional_edges("prepare", _router("PREPARING", "ready"), {"ready": "ready", "cancelled": "cancelled"})
    graph.add_conditional_edges("ready", _router("READY", "assign"), {"assign": "assign", "cancelled": "cancelled"})
    graph.add_edge("assign", "deliver")
    graph.add_edge("deliver", END)
    graph.add_edge("cancelled", END)

    return graph
