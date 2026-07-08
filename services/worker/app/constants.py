import os

ORDERS_TOPIC = "orders.incoming"
EVENTS_TOPIC = "pipeline.events"
CONSUMER_GROUP = "pipeline-workers"

TERMINAL_STAGES = {"DELIVERED", "CANCELLED", "FAILED"}
CANCELLABLE_STAGES = {"PLACED", "CONFIRMED", "PREPARING", "READY"}

# Global circuit breaker: counts every failed downstream-call attempt for an
# order, persisted in Postgres so it survives worker crashes and Kafka
# redeliveries. Once exceeded, the order is given up on rather than retried
# forever against a permanently broken downstream.
MAX_ATTEMPTS = int(os.environ.get("MAX_ATTEMPTS", "20"))
