from __future__ import annotations

import argparse

from broker import MemoryQueueBroker, RedisQueueBroker
from store import SQLiteResultStore
from worker import Worker


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="Distributed task queue demo")
    parser.add_argument("--broker", choices=["memory", "redis"], default="memory")
    parser.add_argument("--redis-url", default="redis://localhost:6379/0")
    parser.add_argument("--db", default="task_queue.sqlite3")
    parser.add_argument("--queue", default="default")
    parser.add_argument("command", choices=["dashboard", "worker"], nargs="?", default="dashboard")
    return parser


def make_broker(args: argparse.Namespace):
    if args.broker == "redis":
        return RedisQueueBroker(redis_url=args.redis_url)
    return MemoryQueueBroker()


def run_dashboard(args: argparse.Namespace) -> None:
    broker = make_broker(args)
    store = SQLiteResultStore(args.db)
    stats = broker.stats(args.queue)
    print(f'[BROKER] Listening on {args.redis_url if args.broker == "redis" else "memory://local"}')
    print(f'[BROKER] Queue "{args.queue}" — {stats["pending"]} pending, {stats["workers"]} workers connected')
    for line in store.snapshot_lines(args.queue):
        print(line)


def run_worker(args: argparse.Namespace) -> None:
    broker = make_broker(args)
    store = SQLiteResultStore(args.db)
    worker = Worker(broker=broker, store=store, worker_id="worker-1", queue=args.queue)
    worker.run_forever()


def main() -> None:
    args = build_parser().parse_args()
    if args.command == "worker":
        run_worker(args)
    else:
        run_dashboard(args)


if __name__ == "__main__":
    main()
