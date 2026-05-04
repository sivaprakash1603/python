from __future__ import annotations

from dataclasses import dataclass, field, asdict
from enum import StrEnum
from typing import Any, Callable, Literal
import json
import pickle
import time
import uuid


class TaskStatus(StrEnum):
    PENDING = "PENDING"
    STARTED = "STARTED"
    SUCCESS = "SUCCESS"
    RETRY = "RETRY"
    FAILURE = "FAILURE"
    DEAD_LETTER = "DEAD_LETTER"


@dataclass(slots=True)
class TaskResult:
    task_id: str
    status: TaskStatus
    result: Any = None
    error: str | None = None
    retries: int = 0
    started_at: float | None = None
    completed_at: float | None = None
    worker_id: str | None = None

    @property
    def duration(self) -> float | None:
        if self.started_at is None or self.completed_at is None:
            return None
        return round(self.completed_at - self.started_at, 2)


@dataclass(slots=True)
class TaskEnvelope:
    task_id: str
    task_name: str
    queue: str
    args: tuple[Any, ...] = field(default_factory=tuple)
    kwargs: dict[str, Any] = field(default_factory=dict)
    status: TaskStatus = TaskStatus.PENDING
    retries: int = 0
    max_retries: int = 3
    created_at: float = field(default_factory=time.time)
    started_at: float | None = None
    completed_at: float | None = None
    worker_id: str | None = None
    result: Any = None
    error: str | None = None

    @classmethod
    def new(
        cls,
        task_name: str,
        queue: str = "default",
        args: tuple[Any, ...] = (),
        kwargs: dict[str, Any] | None = None,
        max_retries: int = 3,
    ) -> "TaskEnvelope":
        return cls(
            task_id=uuid.uuid4().hex[:6],
            task_name=task_name,
            queue=queue,
            args=args,
            kwargs={} if kwargs is None else dict(kwargs),
            max_retries=max_retries,
        )

    def to_dict(self) -> dict[str, Any]:
        payload = asdict(self)
        payload["status"] = self.status.value
        return payload

    @classmethod
    def from_dict(cls, payload: dict[str, Any]) -> "TaskEnvelope":
        payload = dict(payload)
        payload["status"] = TaskStatus(payload.get("status", TaskStatus.PENDING))
        payload["args"] = tuple(payload.get("args", ()))
        payload["kwargs"] = dict(payload.get("kwargs", {}))
        return cls(**payload)

    def dumps(self) -> str:
        return json.dumps(self.to_dict(), separators=(",", ":"), ensure_ascii=True)

    @classmethod
    def loads(cls, raw: str) -> "TaskEnvelope":
        return cls.from_dict(json.loads(raw))

    def encode_args(self) -> bytes:
        return pickle.dumps({"args": self.args, "kwargs": self.kwargs}, protocol=pickle.HIGHEST_PROTOCOL)

    @classmethod
    def decode_args(cls, raw: bytes) -> tuple[tuple[Any, ...], dict[str, Any]]:
        payload = pickle.loads(raw)
        return tuple(payload["args"]), dict(payload["kwargs"])


TaskCallable = Callable[..., Any]
TaskOutcome = Literal["success", "retry", "failure", "dead_letter"]
