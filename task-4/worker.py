from __future__ import annotations

from dataclasses import dataclass
from time import sleep, time
from typing import Any

from broker import QueueBroker
from models import TaskEnvelope, TaskStatus
from registry import get_task
from store import SQLiteResultStore


@dataclass(slots=True)
class WorkerOutcome:
    task: TaskEnvelope
    result: Any | None = None
    error: str | None = None


class Worker:
    def __init__(
        self,
        broker: QueueBroker,
        store: SQLiteResultStore,
        worker_id: str,
        queue: str = "default",
        max_poll_seconds: int = 1,
        retry_base_delay: int = 2,
        max_retries: int = 3,
    ) -> None:
        self.broker = broker
        self.store = store
        self.worker_id = worker_id
        self.queue = queue
        self.max_poll_seconds = max_poll_seconds
        self.retry_base_delay = retry_base_delay
        self.max_retries = max_retries

    def _backoff_delay(self, retries: int) -> int:
        return self.retry_base_delay * (2 ** max(0, retries - 1))

    def handle_once(self) -> WorkerOutcome | None:
        task = self.broker.claim(self.queue, timeout=self.max_poll_seconds)
        if task is None:
            return None

        task.worker_id = self.worker_id
        if task.started_at is None:
            task.started_at = time()
        self.store.mark_started(task, self.worker_id)

        try:
            result = get_task(task.task_name)(*task.args, **task.kwargs)
        except Exception as exc:  # pragma: no cover - exercised by failure-path tests
            task.retries += 1
            task.error = f"{type(exc).__name__}: {exc}"
            task.completed_at = time()
            self.store.mark_failed(task, task.error)

            if task.retries <= min(task.max_retries, self.max_retries):
                task.status = TaskStatus.RETRY
                self.store.upsert_task(task)
                delay = self._backoff_delay(task.retries)
                self.broker.schedule_retry(task, delay)
                return WorkerOutcome(task=task, error=task.error)

            task.status = TaskStatus.DEAD_LETTER
            self.broker.move_to_dead_letter(task, task.error)
            self.store.upsert_task(task)
            return WorkerOutcome(task=task, error=task.error)

        task.result = result
        task.status = TaskStatus.SUCCESS
        self.store.mark_finished(task, result=result, status=TaskStatus.SUCCESS)
        return WorkerOutcome(task=task, result=result)

    def run_forever(self) -> None:
        while True:
            self.broker.move_due_tasks()
            outcome = self.handle_once()
            if outcome is None:
                sleep(0.1)
