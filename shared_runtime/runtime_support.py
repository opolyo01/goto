import asyncio
import time
from dataclasses import dataclass, field


@dataclass
class ServiceRuntimeState:
    producer_ready: bool = False
    tasks: dict[str, asyncio.Task] = field(default_factory=dict)
    last_outbox_sweep_at: float | None = None
    last_outbox_publish_at: float | None = None
    last_outbox_error: str | None = None

    def register(self, name: str, task: asyncio.Task | None):
        if task is not None:
            self.tasks[name] = task

    def task_status(self) -> dict[str, bool]:
        return {name: not task.done() for name, task in self.tasks.items()}

    def record_outbox_summary(self, summary: dict):
        if summary["published"] > 0:
            self.last_outbox_publish_at = time.monotonic()
        if summary["failed"] > 0:
            self.last_outbox_error = summary["last_error"]
        elif summary["published"] > 0:
            self.last_outbox_error = None


def seconds_since(ts: float | None) -> float | None:
    if ts is None:
        return None
    return round(max(time.monotonic() - ts, 0.0), 3)


async def run_outbox_publisher_forever(runtime: ServiceRuntimeState, publish_batch, error_prefix: str):
    while True:
        runtime.last_outbox_sweep_at = time.monotonic()
        try:
            summary = await publish_batch()
            runtime.record_outbox_summary(summary)
            if summary["processed"] == 0:
                await asyncio.sleep(0.5)
        except Exception as exc:
            runtime.last_outbox_error = str(exc)
            print(f"{error_prefix}: {exc}")
            await asyncio.sleep(1)
