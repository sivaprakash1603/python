from __future__ import annotations

import json
import sqlite3
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from models import TaskEnvelope, TaskResult, TaskStatus


@dataclass(slots=True)
class StoredTask:
    task_id: str
    task_name: str
    queue: str
    status: str
    retries: int
    created_at: float
    started_at: float | None
    completed_at: float | None
    worker_id: str | None
    result: str | None
    error: str | None

    @property
    def duration(self) -> float | None:
        if self.started_at is None or self.completed_at is None:
            return None
        return round(self.completed_at - self.started_at, 2)


class SQLiteResultStore:
    def __init__(self, db_path: str) -> None:
        self.db_path = Path(db_path)
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        self._init_schema()

    def _connect(self) -> sqlite3.Connection:
        conn = sqlite3.connect(self.db_path)
        conn.row_factory = sqlite3.Row
        return conn

    def _init_schema(self) -> None:
        with self._connect() as conn:
            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS task_results (
                    task_id TEXT PRIMARY KEY,
                    task_name TEXT NOT NULL,
                    queue_name TEXT NOT NULL,
                    status TEXT NOT NULL,
                    retries INTEGER NOT NULL,
                    created_at REAL NOT NULL,
                    started_at REAL,
                    completed_at REAL,
                    worker_id TEXT,
                    result_json TEXT,
                    error TEXT
                )
                """
            )
            conn.execute("CREATE INDEX IF NOT EXISTS idx_task_results_queue_status ON task_results(queue_name, status)")
            conn.execute("CREATE INDEX IF NOT EXISTS idx_task_results_created_at ON task_results(created_at)")
            conn.commit()

    def upsert_task(self, task: TaskEnvelope) -> None:
        with self._connect() as conn:
            conn.execute(
                """
                INSERT INTO task_results (
                    task_id, task_name, queue_name, status, retries, created_at,
                    started_at, completed_at, worker_id, result_json, error
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(task_id) DO UPDATE SET
                    task_name = excluded.task_name,
                    queue_name = excluded.queue_name,
                    status = excluded.status,
                    retries = excluded.retries,
                    created_at = excluded.created_at,
                    started_at = excluded.started_at,
                    completed_at = excluded.completed_at,
                    worker_id = excluded.worker_id,
                    result_json = excluded.result_json,
                    error = excluded.error
                """,
                (
                    task.task_id,
                    task.task_name,
                    task.queue,
                    task.status.value,
                    task.retries,
                    task.created_at,
                    task.started_at,
                    task.completed_at,
                    task.worker_id,
                    json.dumps(task.result, ensure_ascii=True, default=str) if task.result is not None else None,
                    task.error,
                ),
            )
            conn.commit()

    def mark_started(self, task: TaskEnvelope, worker_id: str) -> None:
        task.status = TaskStatus.STARTED
        task.worker_id = worker_id
        if task.started_at is None:
            task.started_at = __import__("time").time()
        self.upsert_task(task)

    def mark_finished(self, task: TaskEnvelope, result: Any, status: TaskStatus) -> None:
        task.completed_at = __import__("time").time()
        task.status = status
        task.result = result
        task.error = None if status == TaskStatus.SUCCESS else task.error
        self.upsert_task(task)

    def mark_failed(self, task: TaskEnvelope, error: str) -> None:
        task.completed_at = __import__("time").time()
        task.error = error
        self.upsert_task(task)

    def fetch_all(self, queue: str = "default") -> list[StoredTask]:
        with self._connect() as conn:
            rows = conn.execute(
                """
                SELECT task_id, task_name, queue_name, status, retries, created_at,
                       started_at, completed_at, worker_id, result_json, error
                FROM task_results
                WHERE queue_name = ?
                ORDER BY created_at ASC
                """,
                (queue,),
            ).fetchall()
        return [
            StoredTask(
                task_id=row["task_id"],
                task_name=row["task_name"],
                queue=row["queue_name"],
                status=row["status"],
                retries=row["retries"],
                created_at=row["created_at"],
                started_at=row["started_at"],
                completed_at=row["completed_at"],
                worker_id=row["worker_id"],
                result=row["result_json"],
                error=row["error"],
            )
            for row in rows
        ]

    def snapshot_lines(self, queue: str = "default") -> list[str]:
        rows = self.fetch_all(queue)
        lines = [
            "+----------+--------+-----------+--------+-------------+",
            "| Task ID  | Func   | Status    | Retries| Duration    |",
            "+----------+--------+-----------+--------+-------------+",
        ]
        for row in rows:
            duration = "—" if row.duration is None else f"{row.duration:.2f}s"
            lines.append(
                f"| {row.task_id:<8} | {row.task_name[:6]:<6} | {row.status:<9} | {row.retries:<6} | {duration:<11} |"
            )
        lines.append("+----------+--------+-----------+--------+-------------+")
        return lines
