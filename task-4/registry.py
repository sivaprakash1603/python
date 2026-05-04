from __future__ import annotations

from collections.abc import Callable
from typing import Any

_TASK_REGISTRY: dict[str, Callable[..., Any]] = {}


def task(name: str | None = None):
    def decorator(func: Callable[..., Any]) -> Callable[..., Any]:
        task_name = name or func.__name__
        _TASK_REGISTRY[task_name] = func
        return func

    return decorator


def register(func: Callable[..., Any], name: str | None = None) -> Callable[..., Any]:
    task_name = name or func.__name__
    _TASK_REGISTRY[task_name] = func
    return func


def get_task(name: str) -> Callable[..., Any]:
    try:
        return _TASK_REGISTRY[name]
    except KeyError as exc:
        raise KeyError(f"Unknown task: {name}") from exc


def list_tasks() -> list[str]:
    return sorted(_TASK_REGISTRY)


@task("generate_thumbnail")
def generate_thumbnail(image_id: int, size: tuple[int, int]) -> str:
    return f"/thumbs/{image_id}_{size[0]}x{size[1]}.jpg"


@task("send_email")
def send_email(to: str, template: str) -> str:
    return "email_sent"
