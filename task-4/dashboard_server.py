from __future__ import annotations

import argparse
import json
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path
from urllib.parse import urlparse

from store import SQLiteResultStore


HTML = """<!doctype html>
<html lang="en">
<head>
  <meta charset="utf-8" />
  <meta name="viewport" content="width=device-width, initial-scale=1" />
  <title>Task Queue Dashboard</title>
  <style>
    :root {
      color-scheme: dark;
      --bg: #0b1020;
      --panel: #111833;
      --panel-2: #0f1630;
      --text: #e7ecff;
      --muted: #9aa7d1;
      --line: #243055;
      --accent: #70d6ff;
      --good: #5dffb0;
      --warn: #ffd36e;
      --bad: #ff8fa3;
      font-family: ui-sans-serif, system-ui, -apple-system, BlinkMacSystemFont, 'Segoe UI', sans-serif;
    }
    body { margin: 0; background: radial-gradient(circle at top, #18244b, var(--bg) 52%); color: var(--text); }
    .wrap { max-width: 1100px; margin: 0 auto; padding: 32px 20px 56px; }
    h1 { margin: 0 0 8px; font-size: 2rem; letter-spacing: -0.03em; }
    p { margin: 0 0 24px; color: var(--muted); }
    .stats { display: grid; grid-template-columns: repeat(auto-fit, minmax(180px, 1fr)); gap: 14px; margin-bottom: 20px; }
    .card { background: linear-gradient(180deg, rgba(255,255,255,0.05), rgba(255,255,255,0.02)); border: 1px solid var(--line); border-radius: 18px; padding: 18px; box-shadow: 0 20px 60px rgba(0,0,0,0.25); }
    .card .label { color: var(--muted); font-size: 0.82rem; text-transform: uppercase; letter-spacing: 0.1em; }
    .card .value { font-size: 2rem; margin-top: 8px; font-weight: 700; }
    table { width: 100%; border-collapse: collapse; overflow: hidden; border-radius: 18px; background: rgba(8, 12, 26, 0.6); border: 1px solid var(--line); }
    th, td { padding: 14px 16px; text-align: left; border-bottom: 1px solid rgba(255,255,255,0.05); }
    th { font-size: 0.78rem; color: var(--muted); text-transform: uppercase; letter-spacing: 0.12em; background: rgba(255,255,255,0.03); }
    tr:hover td { background: rgba(255,255,255,0.02); }
    .pill { display: inline-flex; align-items: center; gap: 8px; border-radius: 999px; padding: 5px 10px; font-size: 0.78rem; font-weight: 700; }
    .pending { color: var(--warn); background: rgba(255, 211, 110, 0.12); }
    .success { color: var(--good); background: rgba(93, 255, 176, 0.12); }
    .retry { color: var(--accent); background: rgba(112, 214, 255, 0.12); }
    .failure, .dead_letter { color: var(--bad); background: rgba(255, 143, 163, 0.12); }
    .footer { margin-top: 18px; color: var(--muted); font-size: 0.9rem; }
  </style>
</head>
<body>
  <div class="wrap">
    <h1>Distributed Task Queue</h1>
    <p>Live task state from the SQLite result backend, refreshed every second.</p>
    <section class="stats">
      <div class="card"><div class="label">Pending</div><div class="value" id="pending">0</div></div>
      <div class="card"><div class="label">Active rows</div><div class="value" id="count">0</div></div>
      <div class="card"><div class="label">Retries</div><div class="value" id="retries">0</div></div>
      <div class="card"><div class="label">Dead letters</div><div class="value" id="dead">0</div></div>
    </section>
    <table>
      <thead>
        <tr>
          <th>Task ID</th>
          <th>Function</th>
          <th>Status</th>
          <th>Retries</th>
          <th>Duration</th>
          <th>Worker</th>
          <th>Error</th>
        </tr>
      </thead>
      <tbody id="rows"></tbody>
    </table>
    <div class="footer" id="updated">Waiting for first refresh...</div>
  </div>
  <script>
    async function refresh() {
      const response = await fetch('/api/tasks');
      const payload = await response.json();
      document.getElementById('pending').textContent = payload.pending;
      document.getElementById('count').textContent = payload.tasks.length;
      document.getElementById('retries').textContent = payload.retries;
      document.getElementById('dead').textContent = payload.dead_letter;
      document.getElementById('updated').textContent = 'Last updated ' + new Date().toLocaleTimeString();
      const rows = payload.tasks.map(task => {
        const statusClass = String(task.status).toLowerCase();
        const duration = task.duration === null ? '—' : task.duration.toFixed(2) + 's';
        return `<tr>
          <td>${task.task_id}</td>
          <td>${task.task_name}</td>
          <td><span class="pill ${statusClass}">${task.status}</span></td>
          <td>${task.retries}</td>
          <td>${duration}</td>
          <td>${task.worker_id ?? '—'}</td>
          <td>${task.error ?? '—'}</td>
        </tr>`;
      }).join('');
      document.getElementById('rows').innerHTML = rows || '<tr><td colspan="7">No tasks yet.</td></tr>';
    }
    refresh();
    setInterval(refresh, 1000);
  </script>
</body>
</html>
"""


class TaskDashboardHandler(BaseHTTPRequestHandler):
    store: SQLiteResultStore
    queue_name: str = "default"

    def do_GET(self) -> None:  # noqa: N802
        parsed = urlparse(self.path)
        if parsed.path == "/":
            body = HTML.encode("utf-8")
            self.send_response(200)
            self.send_header("Content-Type", "text/html; charset=utf-8")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)
            return

        if parsed.path == "/api/tasks":
            rows = self.store.fetch_all(self.queue_name)
            payload = {
                "pending": sum(1 for row in rows if row.status == "PENDING"),
                "retries": sum(row.retries for row in rows),
                "dead_letter": sum(1 for row in rows if row.status == "DEAD_LETTER"),
                "tasks": [
                    {
                        "task_id": row.task_id,
                        "task_name": row.task_name,
                        "status": row.status,
                        "retries": row.retries,
                        "duration": row.duration,
                        "worker_id": row.worker_id,
                        "error": row.error,
                    }
                    for row in rows
                ],
            }
            body = json.dumps(payload, ensure_ascii=True).encode("utf-8")
            self.send_response(200)
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)
            return

        self.send_error(404, "Not found")

    def log_message(self, format: str, *args) -> None:  # noqa: A003
        return


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="Task queue browser dashboard")
    parser.add_argument("--db", default="task_queue.sqlite3")
    parser.add_argument("--queue", default="default")
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=8000)
    return parser


def main() -> None:
    args = build_parser().parse_args()
    store = SQLiteResultStore(args.db)
    handler = type("ConfiguredTaskDashboardHandler", (TaskDashboardHandler,), {"store": store, "queue_name": args.queue})
    server = HTTPServer((args.host, args.port), handler)
    print(f"Task dashboard listening on http://{args.host}:{args.port}")
    server.serve_forever()


if __name__ == "__main__":
    main()
