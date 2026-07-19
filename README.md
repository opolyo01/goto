# The Order Pipeline

A food-delivery order pipeline: ingestion → fulfillment (flaky restaurant/courier
systems) → delivery, with a live ops dashboard, a controllable load generator, and
chaos hooks to break things on demand.

Stack: **FastAPI** (ingestion/API), **LangGraph** (per-order workflow engine),
**Kafka** (KRaft, single broker — the work queue and event bus), **Postgres**
(business state + LangGraph checkpoints), **OpenAI** (structured failed-order
diagnosis), **React** (dashboard), all wired with **docker-compose**.

## Run it

```
docker compose up --build
```

The order pipeline does not require an API key. To enable AI diagnosis for
orders that reach `FAILED`, export a key before starting the stack:

```
export OPENAI_API_KEY="your-key"
export OPENAI_MODEL="gpt-4o-mini"
docker compose up --build
```

`OPENAI_MODEL` defaults to `gpt-4o-mini` and can be overridden. The model is
advisory: it cannot retry or mutate an order, and model/API failures never
change the order's durable `FAILED` status.

To send production diagnosis traces to Braintrust, load the key created by the
Braintrust wizard and identify the target project before starting Compose:

```
set -a
source .env.braintrust
set +a
export BRAINTRUST_PROJECT_ID="73377087-aee6-4491-9ac6-31789560e8cb"
docker compose up --build
```

Each failed order appears as a `diagnose_failed_order` trace containing
`load_failure_context` and `persist_failure_diagnosis` tool spans plus a nested
OpenAI LLM span with latency, token usage, cache metrics, and estimated cost.

First build takes a few minutes (Kafka image + Python/Node deps). Once healthy:

| Service | URL | What it's for |
|---|---|---|
| Dashboard | http://localhost:5173 | Live ops view — start here |
| API | http://localhost:4000 | Order ingestion, `/metrics`, `/stream` (SSE) |
| Load generator | http://localhost:4003 | Order traffic control |
| Restaurant sim | http://localhost:4001 | Flaky downstream #1 |
| Courier sim | http://localhost:4002 | Flaky downstream #2 |
| Postgres | localhost:5432 | `orders`/`postgres` |
| Kafka | localhost:9092 | `orders.incoming`, `pipeline.events` topics |

The load generator starts sending orders immediately at a low steady rate, so the
dashboard has something to show right away.

To run more worker replicas (more pipeline throughput):
```
docker compose up -d --scale worker=4
```

Base images are pulled from `mirror.gcr.io` (Google's public Docker Hub
mirror) instead of `docker.io` directly — it's what this was built and
tested against, and it sidesteps Docker Hub's rate limiting. Swap the `FROM`
lines back to plain `python:3.12-slim` / `node:22-alpine` / `postgres:16-alpine`
/ `apache/kafka:3.7.0` / `nginx:alpine` if you'd rather pull from Docker Hub.

## Driving load

**From the dashboard:** the "Load generator" panel has a rate slider and a
"🔥 Cause dinner rush" button (8x traffic for 30s — click it more than once to
stack a longer/heavier rush).

**From the API directly:**
```
curl -X POST "http://localhost:4003/control?ratePerSecond=10"
curl -X POST "http://localhost:4003/dinner-rush?multiplier=10&durationMs=60000"
curl -X POST "http://localhost:4003/control?running=false"   # pause
```

**Order ingress contract:** `POST /orders` now requires either an
`Idempotency-Key` header or an explicit `id` in the request body. The load
generator provides both automatically. A manual example:
```
curl -X POST http://localhost:4000/orders \
  -H 'Content-Type: application/json' \
  -H 'Idempotency-Key: demo-order-123' \
  -d '{"customerId":"customer-1","restaurantId":"restaurant-2","items":[{"name":"Burger","qty":2,"priceCents":999}]}'
```

## Triggering failures

**Break a downstream system** (dashboard has a button per system, or):
```
curl -X POST http://localhost:4001/chaos/outage -H 'Content-Type: application/json' \
  -d '{"enabled": true, "durationMs": 20000}'   # restaurant system down for 20s
curl -X POST http://localhost:4002/chaos/outage -d '{"enabled": false}'  # restore courier system
```
Both sims also fail randomly on their own (~8-10% of calls) and add
150ms-3.5s of random latency per call, even outside of an outage window —
"flaky" is the steady state, not a special mode.

## Evaluate the AI diagnosis

The Braintrust eval calls the same `diagnose_failure()` function used by the
worker against eight curated failure cases. The dataset covers downstream
timeouts and auth failures, invalid order data, workflow bugs, infrastructure
outages, insufficient evidence, and a prompt-injection attempt embedded in an
error message.

Install the eval-only dependency set and run an experiment:

```
.venv/bin/pip install -r evals/requirements.txt
export OPENAI_API_KEY="your-openai-key"
export OPENAI_MODEL="gpt-4o-mini"
export BRAINTRUST_API_KEY="your-braintrust-key"
export BRAINTRUST_PROJECT="My Project"
.venv/bin/braintrust eval evals/eval_failure_diagnosis.py
```

Braintrust records separate scores for category accuracy, retry-decision
accuracy, structured-output validity, and uncertainty calibration. Experiment
metadata includes the OpenAI model, prompt version, and dataset version, so
prompt/model changes can be compared rather than judged from a few examples.

To exercise the eval locally without uploading an experiment to Braintrust:

```
.venv/bin/braintrust eval --no-send-logs evals/eval_failure_diagnosis.py
```

The local mode still calls the configured OpenAI model. Optional controls are
`BRAINTRUST_PROJECT`, `BRAINTRUST_EVAL_CONCURRENCY`, and
`BRAINTRUST_TRIAL_COUNT`.

**Kill a worker mid-flight** (the crash-recovery demo):
```
docker kill -s SIGKILL <container id of one order-pipeline-worker-* container>
```
`restart: unless-stopped` brings it back; meanwhile the other replica(s) pick up
its in-flight work via Kafka's consumer-group rebalance. Watch `queue.lag` and
`queue.activeWorkers` on the dashboard dip and recover, and `failed` stay flat —
no order should be lost or stuck forever.

## What to watch during the demo

- **KPI row**: in-flight, delivered, failed, avg fulfillment time, queue lag,
  active workers.
- **Throughput chart**: placed vs. delivered vs. failed per minute — a burst shows
  up as the blue line spiking ahead of green, then green catching up.
- **Stage funnel**: where orders are piling up right now (a stuck stage under
  chaos is very visible here).
- **Downstream health panel**: per-system success rate, p50/p95 latency,
  dedup count (idempotency actually kicking in), outage toggle.
- **Recent activity**: live event feed, including failed-attempt log lines and a
  one-click "Retry" for orders that gave up. With `OPENAI_API_KEY` configured,
  terminal failures also show a structured AI diagnosis and suggested operator
  action.
- **Container health**: `docker compose ps` should show `healthy` for `api`,
  `worker`, both sims, Kafka, and Postgres; the worker now exposes its own
  internal `/health` endpoint so a stuck consumer is visible as unhealthy.

## Architecture

```
load-generator ──POST /orders──▶ api ──tx──▶ postgres (orders, order_events,
                                   │          order_requests, outbox_messages)
                                   │                        ▲
                                   └──outbox publish──────▶ kafka             │
                                      orders.incoming       │  (business state,
                                        │                   │   queryable by the
                                        ▼                   │   dashboard)
                              worker (N replicas) ──────────┘
                                 │  runs a LangGraph StateGraph per order,
                                 │  checkpointed into postgres (thread_id = order)
                                 ├──HTTP──▶ restaurant-sim (flaky)
                                 ├──HTTP──▶ courier-sim (flaky)
                                 ├──on FAILED──▶ OpenAI structured diagnosis
                                 └──tx + outbox publish──▶ kafka pipeline.events
                                                             │
                                                             ▼
                                                 api (SSE fan-out) ──▶ dashboard
```

- **Order lifecycle**: `PLACED → CONFIRMED → PREPARING → READY →
  OUT_FOR_DELIVERY → DELIVERED`, with `CANCELLED` (only from a cancellable
  stage) and `FAILED` (attempts exhausted) as the other two terminal states.
- **`orders` / `order_events` in Postgres** are the business source of truth —
  what the dashboard queries, what "how many orders are in READY right now"
  means. `order_events` is an append-only audit trail (every attempt, success
  or failure, gets a row), which is what lets you prove after a chaos run that
  nothing was silently dropped.
- **Ingress idempotency** lives at the API boundary. Every create-order request
  must have a stable identity (`Idempotency-Key` or explicit order ID); the API
  stores that in `order_requests` and will return the original order on retry,
  while rejecting reuse of the same key for a different payload.
- **Kafka `orders.incoming`**, keyed by `order_id`, is the trigger queue: "go
  advance this order." Keying by order ID means every message for a given
  order lands on the same partition, so Kafka itself guarantees only one
  consumer is ever advancing a given order at a time — that's the main reason
  Kafka was picked over, say, a plain work-stealing queue.
- **Outbox publishing** decouples business correctness from Kafka availability.
  Order creation, retries, and worker state transitions are committed to
  Postgres first, with Kafka messages recorded in `outbox_messages` and
  published asynchronously. If Kafka blips, orders are delayed rather than
  lost or incorrectly marked failed.
- **LangGraph** owns per-order orchestration. Each stage is a graph node that
  makes one downstream HTTP call; nodes carry a `RetryPolicy` (exponential
  backoff, several attempts) so LangGraph retries a flaky call automatically.
  The graph is checkpointed into Postgres per node (`thread_id = order_id`),
  so if a worker process dies mid-call, whichever consumer picks up the
  redelivered Kafka message resumes the *same* LangGraph thread from its last
  completed node — not from scratch.
- **Idempotency keys** (`{order_id}:{from}->{to}`) go out on every downstream
  call. Both sims cache the result per key for 5 minutes, so a retried or
  redelivered call that already succeeded once returns the cached result
  instead of dispatching a second courier or double-confirming an order — the
  dashboard's "deduped" counter is this mechanism actually firing.
- **`attempt_count`** on the order row is a global failed-attempt circuit
  breaker (default cap 20) independent of any single LangGraph run — it
  survives worker crashes and Kafka redeliveries, so a genuinely poison order
  still gets marked `FAILED` and surfaced (with a "Retry" button), instead of
  retrying forever.
- **AI failure interpretation is structured and advisory.** Once `FAILED` is
  committed, the worker sends a data-minimized order/event history to the
  OpenAI Responses API and validates the result against a Pydantic schema. The
  category, evidence, confidence, retry recommendation, and suggested action
  are saved in `order_failure_diagnoses`. They are displayed to operators but
  never execute an action. Missing credentials, timeouts, or model failures
  fail open so deterministic order processing remains independent of AI.
- **Braintrust evaluates the AI boundary offline.** Curated cases and
  deterministic code scorers measure the classification and retry advice that
  operators depend on. The production worker uses the Braintrust SDK only for
  optional tracing; the datasets and eval runner remain isolated under `evals/`.
- **Workers process orders concurrently**, not one Kafka message at a time —
  each replica pulls a batch and runs up to `WORKER_CONCURRENCY` (default 30)
  order-graphs in parallel, since each one spends almost all its time waiting
  on downstream I/O. Offsets commit once the whole batch is done, so a crash
  mid-batch redelivers the batch, not just one message.
- **Dashboard** connects over SSE for live events + a 1s stats snapshot; the
  load-generator and chaos-outage controls are called directly from the
  browser against each service's published port (no proxying through the
  API) to keep the demo controls trivially inspectable.
- **Health signals** now include more than DB reachability: the API healthcheck
  tracks its event-consumer / outbox / snapshot tasks, and the worker has a
  dedicated internal health endpoint that verifies its Kafka consumer and
  outbox publisher loops are still ticking.

## Key decisions & trade-offs

- **Kafka over Redis Streams/SQS-style queues** — mainly for the
  partition-per-order-key exclusivity guarantee described above, and because
  it's a genuinely common choice for this kind of event-driven pipeline. Cost:
  by far the heaviest piece of the stack to run (JVM, more moving parts) —
  Redis Streams would have been lighter for a single-machine demo, and I'd
  reach for that first as an actual startup's first pipeline.
- **LangGraph remains a durable state machine, not an LLM agent.** I use
  LangGraph purely for its
  checkpoint/resume and per-node retry-policy machinery, which map cleanly
  onto "a multi-step workflow that must survive crashes without redoing
  finished work." The trade-off: it pulls in a fairly large dependency (and
  a mental model built for a different use case) to get durable-execution
  semantics that a hand-rolled state machine + a saved "current stage"
  column could also provide with fewer moving parts and more transparent
  behavior. The LLM is deliberately outside the control path and interprets
  terminal failures for operators; it cannot decide or perform workflow
  transitions. This keeps probabilistic advice separate from deterministic
  fulfillment correctness.
- **Postgres does double duty** (business tables + LangGraph checkpoints).
  Simpler ops (one datastore to run/back up), but it means checkpoint-table
  write volume and business-table write volume share the same instance —
  fine at this scale, would split under real load.
- **At-least-once, not exactly-once.** The system does not attempt exactly-once
  delivery to the downstream systems — it's at-least-once delivery
  (Kafka) + idempotent downstream calls + a CAS'd status column, which
  composes to "effectively once" from the customer's perspective without
  needing distributed transactions. Cost: every downstream call and every
  order-status write has to be written idempotently by hand; nothing enforces
  that globally.
- **Two dedicated flaky-sim services instead of injecting failure in the
  worker itself.** More realistic (they're separately deployable, separately
  breakable services with their own health/metrics endpoints, closer to how
  "some other team's API" actually behaves) and it's what makes the "break
  something on purpose" demo point at a specific, addressable target instead
  of a flag inside the worker.
- **No dead-letter topic.** Given up orders are marked `FAILED` in Postgres
  (visible, queryable, retryable from the dashboard) rather than routed to a
  DLQ topic. Simpler for this scope; a DLQ topic would matter more with
  multiple consumers needing to react to failures independently.
- **Outbox over inline publish.** Slightly more schema and background-loop
  complexity, but it closes the hole where "DB commit succeeded, Kafka send
  failed" could otherwise lose an order or falsely mark a good transition as
  failed.
- **React dashboard, Python everywhere else.** The take-home is full-stack by
  requirement, but the orchestration/pipeline logic is where the interesting
  engineering is, so that's all Python (FastAPI, LangGraph, aiokafka); the
  dashboard is React because a live, smoothly-updating ops view is a much
  better fit for a component-driven UI library with real state management
  than server-rendered templates would be for this specific piece.
- **Custom hand-rolled SVG charts, no charting library.** Small, fully
  under my control (colorblind-safe palette, light/dark mode, hover
  tooltips), and the dashboard's needs (a stage bar chart, a 3-series line
  chart) didn't justify a dependency.
- **What I'd add next**: Prometheus/Grafana for infra-level metrics (the
  dashboard today surfaces business + queue metrics, not container-level
  CPU/memory); a dead-letter topic once there's more than one consumer of
  "this order gave up"; horizontal Postgres read replicas if the dashboard's
  polling became a bottleneck; property-based tests around the state machine
  transitions and the idempotency cache.
