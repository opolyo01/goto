import hashlib
import json
import uuid

from .models import CreateOrderRequest

ORDER_ID_NAMESPACE = uuid.UUID("9ff9aeb2-0206-4a6b-bddd-b3504877e2dd")


class IdempotencyConflictError(ValueError):
    """Raised when an ingress identity is reused for a different payload."""


class MissingIngressIdentityError(ValueError):
    """Raised when the client provides neither a stable key nor an explicit order ID."""


def resolve_ingress_key(idempotency_key: str | None, explicit_order_id: str | None) -> str:
    normalized = (idempotency_key or "").strip()
    if normalized:
        return f"idempotency:{normalized}"
    if explicit_order_id:
        return f"order-id:{explicit_order_id}"
    raise MissingIngressIdentityError("POST /orders requires Idempotency-Key or body.id")


def resolved_order_id(explicit_order_id: str | None, ingress_key: str) -> str:
    if explicit_order_id:
        return explicit_order_id
    return str(uuid.uuid5(ORDER_ID_NAMESPACE, ingress_key))


def canonical_order_payload(body: CreateOrderRequest) -> dict:
    return {
        "id": body.id,
        "customerId": body.customerId,
        "restaurantId": body.restaurantId,
        "items": [item.model_dump(mode="json") for item in body.items],
    }


def fingerprint_order_payload(body: CreateOrderRequest) -> str:
    payload = canonical_order_payload(body)
    encoded = json.dumps(payload, sort_keys=True, separators=(",", ":")).encode()
    return hashlib.sha256(encoded).hexdigest()
