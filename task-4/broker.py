from __future__ import annotations

from collections import deque
from dataclasses import dataclass
from datetime import datetime, timezone
import heapq
import json
import time
from typing import Any, Protocol

from models import TaskEnvelope, TaskStatus


class QueueBroker(Protocol):
    def enqueue(self, task: TaskEnvelope) -> None: ...
    def claim(self, queue: str, timeout: int = 1) -> TaskEnvelope | None: ...
    def schedule_retry(self, task: TaskEnvelope, delay_seconds: int) -> None: ...
    def move_due_tasks(self) -> int: ...
    def move_to_dead_letter(self, task: TaskEnvelope, reason: str) -> None: ...
    def stats(self, queue: str = "default") -> dict[str, int]: ...


@dataclass(slots=True)
class BrokerSnapshot:
    queue: str
    pending: int
    delayed: int
    dead_letter: int
    workers: int = 0

    def render(self) -> str:
        return (
            f'[BROKER] Queue "{self.queue}" — {self.pending} pending, {self.workers} workers connected\n'
            f'[BROKER] Delayed: {self.delayed}, dead-letter: {self.dead_letter}'
        )


class MemoryQueueBroker:
    def __init__(self) -> None:
        self._ready: dict[str, deque[str]] = {}
        self._delayed: list[tuple[float, str, str]] = []
        self._dead_letter: dict[str, list[str]] = {}

    def _ready_queue(self, queue: str) -> deque[str]:
        return self._ready.setdefault(queue, deque())

    def enqueue(self, task: TaskEnvelope) -> None:
        self._ready_queue(task.queue).append(task.dumps())

    def claim(self, queue: str, timeout: int = 1) -> TaskEnvelope | None:
        deadline = time.monotonic() + timeout
        while time.monotonic() <= deadline:
            self.move_due_tasks()
            ready = self._ready_queue(queue)
            if ready:
                return TaskEnvelope.loads(ready.popleft())
            time.sleep(0.05)
        return None

    def schedule_retry(self, task: TaskEnvelope, delay_seconds: int) -> None:
        due = time.time() + delay_seconds
        task.status = TaskStatus.RETRY
        heapq.heappush(self._delayed, (due, task.queue, task.dumps()))

    def move_due_tasks(self) -> int:
        moved = 0
        now = time.time()
        while self._delayed and self._delayed[0][0] <= now:
            _, queue, raw = heapq.heappop(self._delayed)
            self._ready_queue(queue).append(raw)
            moved += 1
        return moved

    def move_to_dead_letter(self, task: TaskEnvelope, reason: str) -> None:
        task.status = TaskStatus.DEAD_LETTER
        task.error = reason
        self._dead_letter.setdefault(task.queue, []).append(task.dumps())

    def stats(self, queue: str = "default") -> dict[str, int]:
        return {
            "pending": len(self._ready_queue(queue)),
            "delayed": sum(1 for _, q, _ in self._delayed if q == queue),
            "dead_letter": len(self._dead_letter.get(queue, [])),
            "workers": 0,
        }

    def dead_letter_items(self, queue: str = "default") -> list[TaskEnvelope]:
        return [TaskEnvelope.loads(raw) for raw in self._dead_letter.get(queue, [])]


class RedisQueueBroker:
    def __init__(self, redis_url: str = "redis://localhost:6379/0", namespace: str = "task_queue") -> None:
        try:
            import redis  # type: ignore
        except ImportError as exc:  # pragma: no cover - dependency guard
            raise RuntimeError("redis-py is required for RedisQueueBroker") from exc

        self.redis = redis.Redis.from_url(redis_url, decode_responses=True)
        self.namespace = namespace

    def _key(self, kind: str, queue: str) -> str:
        return f"{self.namespace}:{kind}:{queue}"

    def enqueue(self, task: TaskEnvelope) -> None:
        self.redis.rpush(self._key("ready", task.queue), task.dumps())

    def claim(self, queue: str, timeout: int = 1) -> TaskEnvelope | None:
        self.move_due_tasks()
        item = self.redis.blpop(self._key("ready", queue), timeout=timeout)
        if not item:
            return None
        _, raw = item
        return TaskEnvelope.loads(raw)

    def schedule_retry(self, task: TaskEnvelope, delay_seconds: int) -> None:
        due = time.time() + delay_seconds
        task.status = TaskStatus.RETRY
        payload = task.dumps()
        self.redis.zadd(self._key("delayed", task.queue), {payload: due})

    def move_due_tasks(self) -> int:
        moved = 0
        now = time.time()
        for delayed_key in self.redis.scan_iter(match=f"{self.namespace}:delayed:*"):
            due_items = self.redis.zrangebyscore(delayed_key, min="-inf", max=now)
            if not due_items:
                continue
            queue = delayed_key.split(":")[-1]
            ready_key = self._key("ready", queue)
            pipe = self.redis.pipeline()
            for raw in due_items:
                pipe.zrem(delayed_key, raw)
                pipe.rpush(ready_key, raw)
                moved += 1
            pipe.execute()
        return moved

    def move_to_dead_letter(self, task: TaskEnvelope, reason: str) -> None:
        task.status = TaskStatus.DEAD_LETTER
        task.error = reason
        self.redis.rpush(self._key("dead", task.queue), task.dumps())

    def stats(self, queue: str = "default") -> dict[str, int]:
        return {
            "pending": int(self.redis.llen(self._key("ready", queue))),
            "delayed": int(self.redis.zcard(self._key("delayed", queue))),
            "dead_letter": int(self.redis.llen(self._key("dead", queue))),
            "workers": int(self.redis.scard(self._key("workers", queue))),
        }

    def register_worker(self, queue: str, worker_id: str) -> None:
        self.redis.sadd(self._key("workers", queue), worker_id)
        self.redis.expire(self._key("workers", queue), 10)

    def unregister_worker(self, queue: str, worker_id: str) -> None:
        self.redis.srem(self._key("workers", queue), worker_id)

    def dead_letter_items(self, queue: str = "default") -> list[TaskEnvelope]:
        return [TaskEnvelope.loads(raw) for raw in self.redis.lrange(self._key("dead", queue), 0, -1)]
