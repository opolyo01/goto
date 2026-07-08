"""Shared "flaky downstream service" simulator building block. Deliberately
duplicated (not shared as a package) between restaurant-sim and courier-sim
so each docker build context stays self-contained -- the file is tiny and
unlikely to diverge in a way that matters for this exercise."""

import asyncio
import random
import time
from dataclasses import dataclass, field


@dataclass
class ChaosState:
    outage_until: float = 0.0
    outage_forced: bool = False
    failure_rate_override: float | None = None
    request_count: int = 0
    success_count: int = 0
    failure_count: int = 0
    deduped_count: int = 0
    latency_samples: list[float] = field(default_factory=list)


state = ChaosState()
_idempotency_cache: dict[str, tuple[dict, float]] = {}
_IDEMPOTENCY_TTL_SECONDS = 5 * 60


def is_in_outage() -> bool:
    return state.outage_forced or time.monotonic() < state.outage_until


def set_outage(enabled: bool, duration_ms: float | None) -> dict:
    if enabled:
        if duration_ms:
            state.outage_until = time.monotonic() + duration_ms / 1000
            state.outage_forced = False
        else:
            state.outage_forced = True
            state.outage_until = 0.0
    else:
        state.outage_forced = False
        state.outage_until = 0.0
    return status_snapshot()


def status_snapshot() -> dict:
    return {
        "outage": is_in_outage(),
        "outageForced": state.outage_forced,
        "outageRemainingMs": max(round((state.outage_until - time.monotonic()) * 1000), 0) if state.outage_until else None,
    }


def set_failure_rate(rate: float | None):
    state.failure_rate_override = rate


def current_failure_rate(default_rate: float) -> float:
    return state.failure_rate_override if state.failure_rate_override is not None else default_rate


def random_latency(min_ms: float, max_ms: float) -> float:
    return (min_ms + random.random() * (max_ms - min_ms)) / 1000


async def sleep_for(seconds: float):
    await asyncio.sleep(seconds)


def record_latency(seconds: float):
    state.latency_samples.append(seconds * 1000)
    if len(state.latency_samples) > 300:
        state.latency_samples.pop(0)


def _percentile(p: float) -> int:
    if not state.latency_samples:
        return 0
    ordered = sorted(state.latency_samples)
    idx = min(len(ordered) - 1, int(p * len(ordered)))
    return round(ordered[idx])


def record_request(success: bool):
    state.request_count += 1
    if success:
        state.success_count += 1
    else:
        state.failure_count += 1


def check_idempotency(key: str) -> dict | None:
    cached = _idempotency_cache.get(key)
    if cached and cached[1] > time.monotonic():
        state.deduped_count += 1
        return cached[0]
    return None


def store_idempotency(key: str, result: dict):
    _idempotency_cache[key] = (result, time.monotonic() + _IDEMPOTENCY_TTL_SECONDS)


def sweep_idempotency_cache():
    now = time.monotonic()
    expired = [k for k, (_, expires_at) in _idempotency_cache.items() if expires_at <= now]
    for k in expired:
        del _idempotency_cache[k]


def stats() -> dict:
    return {
        "requestCount": state.request_count,
        "successCount": state.success_count,
        "failureCount": state.failure_count,
        "dedupedCount": state.deduped_count,
        **status_snapshot(),
        "failureRateOverride": state.failure_rate_override,
        "p50LatencyMs": _percentile(0.5),
        "p95LatencyMs": _percentile(0.95),
    }
