from __future__ import annotations

from broker import MemoryQueueBroker
from cli import run_dashboard
from models import TaskEnvelope
from registry import generate_thumbnail, send_email
from store import SQLiteResultStore
from worker import Worker


def main() -> None:
    broker = MemoryQueueBroker()
    store = SQLiteResultStore("task_queue.sqlite3")

    broker.enqueue(TaskEnvelope.new("generate_thumbnail", args=(4521,), kwargs={"size": (256, 256)}))
    broker.enqueue(TaskEnvelope.new("send_email", args=(), kwargs={"to": "bob@co.com", "template": "welcome"}))

    worker = Worker(broker=broker, store=store, worker_id="worker-1")
    for _ in range(4):
        worker.handle_once()
        broker.move_due_tasks()

    run_dashboard(type("Args", (), {"broker": "memory", "redis_url": "redis://localhost:6379/0", "db": "task_queue.sqlite3", "queue": "default"})())


if __name__ == "__main__":
    main()
