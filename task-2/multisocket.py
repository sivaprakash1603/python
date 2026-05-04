import argparse
import asyncio
import contextlib
import json
import secrets
import sqlite3
from dataclasses import dataclass, field
from datetime import UTC, datetime
from pathlib import Path
from typing import Any, Optional

import websockets

try:
	from websockets.asyncio.server import ServerConnection as WebSocketServerProtocol
except ImportError:
	from websockets.server import WebSocketServerProtocol


def now_iso() -> str:
	return datetime.now(UTC).isoformat()


def log_info(message: str) -> None:
	print(f"[INFO] {message}")


def log_error(message: str) -> None:
	print(f"[ERROR] {message}")


def log_debug(message: str) -> None:
	print(f"[DEBUG] {message}")


def json_dumps(payload: dict[str, Any]) -> str:
	return json.dumps(payload, ensure_ascii=True)


class ChatRepository:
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
				CREATE TABLE IF NOT EXISTS users (
					username TEXT PRIMARY KEY,
					last_seen TEXT NOT NULL
				)
				"""
			)
			conn.execute(
				"""
				CREATE TABLE IF NOT EXISTS messages (
					id INTEGER PRIMARY KEY AUTOINCREMENT,
					ts TEXT NOT NULL,
					sender TEXT NOT NULL,
					recipient TEXT,
					room TEXT,
					body TEXT NOT NULL,
					is_dm INTEGER NOT NULL CHECK (is_dm IN (0, 1))
				)
				"""
			)
			conn.execute("CREATE INDEX IF NOT EXISTS idx_messages_room_ts ON messages(room, ts)")
			conn.execute("CREATE INDEX IF NOT EXISTS idx_messages_dm_ts ON messages(sender, recipient, ts)")
			conn.commit()

	def touch_user(self, username: str) -> None:
		ts = now_iso()
		with self._connect() as conn:
			conn.execute(
				"""
				INSERT INTO users(username, last_seen)
				VALUES (?, ?)
				ON CONFLICT(username)
				DO UPDATE SET last_seen = excluded.last_seen
				""",
				(username, ts),
			)
			conn.commit()

	def store_room_message(self, sender: str, room: str, body: str) -> str:
		ts = now_iso()
		with self._connect() as conn:
			conn.execute(
				"INSERT INTO messages(ts, sender, recipient, room, body, is_dm) VALUES (?, ?, NULL, ?, ?, 0)",
				(ts, sender, room, body),
			)
			conn.commit()
		return ts

	def store_dm(self, sender: str, recipient: str, body: str) -> str:
		ts = now_iso()
		with self._connect() as conn:
			conn.execute(
				"INSERT INTO messages(ts, sender, recipient, room, body, is_dm) VALUES (?, ?, ?, NULL, ?, 1)",
				(ts, sender, recipient, body),
			)
			conn.commit()
		return ts

	def get_room_history(self, room: str, limit: int = 50) -> list[dict[str, Any]]:
		with self._connect() as conn:
			rows = conn.execute(
				"""
				SELECT ts, sender, body
				FROM messages
				WHERE room = ? AND is_dm = 0
				ORDER BY id DESC
				LIMIT ?
				""",
				(room, max(1, min(limit, 200))),
			).fetchall()
		return [dict(row) for row in reversed(rows)]

	def get_dm_history(self, user_a: str, user_b: str, limit: int = 50) -> list[dict[str, Any]]:
		with self._connect() as conn:
			rows = conn.execute(
				"""
				SELECT ts, sender, recipient, body
				FROM messages
				WHERE is_dm = 1
				  AND ((sender = ? AND recipient = ?) OR (sender = ? AND recipient = ?))
				ORDER BY id DESC
				LIMIT ?
				""",
				(user_a, user_b, user_b, user_a, max(1, min(limit, 200))),
			).fetchall()
		return [dict(row) for row in reversed(rows)]

	def search_room_messages(self, room: str, query: str, limit: int = 20) -> list[dict[str, Any]]:
		with self._connect() as conn:
			rows = conn.execute(
				"""
				SELECT ts, sender, body
				FROM messages
				WHERE room = ? AND is_dm = 0 AND body LIKE ?
				ORDER BY id DESC
				LIMIT ?
				""",
				(room, f"%{query}%", max(1, min(limit, 100))),
			).fetchall()
		return [dict(row) for row in rows]


@dataclass
class ClientSession:
	websocket: WebSocketServerProtocol
	session_id: str
	username: str
	status: str = "online"
	joined_rooms: set[str] = field(default_factory=set)
	last_active: float = field(default_factory=lambda: asyncio.get_event_loop().time())


class ChatServer:
	def __init__(self, host: str, port: int, db_path: str, away_after_seconds: int = 90) -> None:
		self.host = host
		self.port = port
		self.repo = ChatRepository(db_path)
		self.away_after_seconds = away_after_seconds
		self.sessions_by_ws: dict[WebSocketServerProtocol, ClientSession] = {}
		self.sessions_by_username: dict[str, ClientSession] = {}
		self.rooms: dict[str, set[str]] = {}
		self._lock = asyncio.Lock()

	async def send_json(self, websocket: WebSocketServerProtocol, payload: dict[str, Any]) -> None:
		await websocket.send(json_dumps(payload))

	async def send_error(self, websocket: WebSocketServerProtocol, message: str) -> None:
		await self.send_json(websocket, {"type": "error", "message": message})

	def _presence_snapshot(self) -> dict[str, str]:
		return {username: session.status for username, session in self.sessions_by_username.items()}

	async def _broadcast_presence(self) -> None:
		payload = {"type": "presence", "users": self._presence_snapshot()}
		await self._broadcast_all(payload)

	async def _broadcast_all(self, payload: dict[str, Any]) -> None:
		if not self.sessions_by_ws:
			return
		message = json_dumps(payload)
		await asyncio.gather(
			*(session.websocket.send(message) for session in self.sessions_by_ws.values()),
			return_exceptions=True,
		)

	async def _broadcast_room(self, room: str, payload: dict[str, Any]) -> None:
		members = self.rooms.get(room, set())
		if not members:
			return
		message = json_dumps(payload)
		tasks = []
		for username in members:
			session = self.sessions_by_username.get(username)
			if session:
				tasks.append(session.websocket.send(message))
		if tasks:
			await asyncio.gather(*tasks, return_exceptions=True)

	async def _safe_send(self, username: str, payload: dict[str, Any]) -> bool:
		session = self.sessions_by_username.get(username)
		if not session:
			return False
		try:
			await session.websocket.send(json_dumps(payload))
			return True
		except websockets.ConnectionClosed:
			return False

	async def _register(self, websocket: WebSocketServerProtocol, username: str) -> Optional[ClientSession]:
		username = username.strip()
		if not username:
			await self.send_error(websocket, "Username is required.")
			return None

		if len(username) > 32:
			await self.send_error(websocket, "Username must be <= 32 characters.")
			return None

		async with self._lock:
			if username in self.sessions_by_username:
				await self.send_error(websocket, f'Username "{username}" is already connected.')
				return None

			session_id = secrets.token_hex(3)
			session = ClientSession(websocket=websocket, session_id=session_id, username=username)
			self.sessions_by_ws[websocket] = session
			self.sessions_by_username[username] = session

		self.repo.touch_user(username)
		log_info(f'User "{username}" connected (session: {session_id})')
		await self.send_json(
			websocket,
			{
				"type": "welcome",
				"session": session_id,
				"username": username,
				"server_time": now_iso(),
				"commands": ["join", "room_message", "dm", "typing", "history", "search", "set_presence"],
			},
		)
		await self._broadcast_presence()
		return session

	async def _unregister(self, websocket: WebSocketServerProtocol) -> None:
		async with self._lock:
			session = self.sessions_by_ws.pop(websocket, None)
			if not session:
				return
			self.sessions_by_username.pop(session.username, None)
			for room in list(session.joined_rooms):
				members = self.rooms.get(room)
				if not members:
					continue
				members.discard(session.username)
				if not members:
					self.rooms.pop(room, None)

		self.repo.touch_user(session.username)
		log_info(f'User "{session.username}" disconnected (session: {session.session_id})')
		await self._broadcast_presence()

	async def _set_presence(self, session: ClientSession, status: str) -> None:
		if status not in {"online", "away"}:
			return
		if session.status != status:
			session.status = status
			await self._broadcast_presence()

	async def _join_room(self, session: ClientSession, room: str) -> None:
		room = room.strip().lstrip("#")
		if not room:
			await self.send_error(session.websocket, "Room is required.")
			return

		async with self._lock:
			members = self.rooms.setdefault(room, set())
			members.add(session.username)
			session.joined_rooms.add(room)

		log_debug(f"{session.username} added to room #{room} in memory")
		log_info(f"{session.username} joined room #{room}")
		history = self.repo.get_room_history(room, limit=50)
		await self.send_json(
			session.websocket,
			{
				"type": "room_joined",
				"room": room,
				"members": sorted(self.rooms.get(room, set())),
				"history": history,
			},
		)

	async def _send_room_message(self, session: ClientSession, room: str, body: str) -> None:
		room = room.strip().lstrip("#")
		body = body.strip()
		if not room or not body:
			await self.send_error(session.websocket, "Both room and message are required.")
			return
		if room not in session.joined_rooms:
			await self.send_error(session.websocket, f"Join #{room} before sending messages.")
			return

		ts = self.repo.store_room_message(session.username, room, body)
		payload = {"type": "message", "scope": "room", "ts": ts, "room": room, "from": session.username, "body": body}
		await self._broadcast_room(room, payload)

	async def _send_dm(self, session: ClientSession, to_user: str, body: str) -> None:
		to_user = to_user.strip()
		body = body.strip()
		if not to_user or not body:
			await self.send_error(session.websocket, "Both recipient and message are required.")
			return
		if to_user == session.username:
			await self.send_error(session.websocket, "Cannot send DM to yourself.")
			return

		ts = self.repo.store_dm(session.username, to_user, body)
		payload = {"type": "dm", "ts": ts, "from": session.username, "to": to_user, "body": body}
		delivered = await self._safe_send(to_user, payload)
		await self.send_json(session.websocket, payload)
		if not delivered:
			await self.send_json(session.websocket, {"type": "system", "message": f"{to_user} is offline. DM persisted for history."})

	async def _send_typing(self, session: ClientSession, room: str, is_typing: bool) -> None:
		room = room.strip().lstrip("#")
		if not room or room not in session.joined_rooms:
			return
		payload = {"type": "typing", "room": room, "from": session.username, "is_typing": bool(is_typing)}
		await self._broadcast_room(room, payload)

	async def _send_history(self, session: ClientSession, payload: dict[str, Any]) -> None:
		scope = str(payload.get("scope", "room"))
		limit = int(payload.get("limit", 50))
		if scope == "room":
			room = str(payload.get("room", "")).strip().lstrip("#")
			if not room:
				await self.send_error(session.websocket, "room is required for room history.")
				return
			items = self.repo.get_room_history(room, limit)
			await self.send_json(session.websocket, {"type": "history", "scope": "room", "room": room, "items": items})
			return
		if scope == "dm":
			with_user = str(payload.get("with", "")).strip()
			if not with_user:
				await self.send_error(session.websocket, "with is required for dm history.")
				return
			items = self.repo.get_dm_history(session.username, with_user, limit)
			await self.send_json(session.websocket, {"type": "history", "scope": "dm", "with": with_user, "items": items})
			return
		await self.send_error(session.websocket, "history scope must be room or dm.")

	async def _send_search(self, session: ClientSession, payload: dict[str, Any]) -> None:
		room = str(payload.get("room", "")).strip().lstrip("#")
		query = str(payload.get("query", "")).strip()
		limit = int(payload.get("limit", 20))
		if not room or not query:
			await self.send_error(session.websocket, "room and query are required for search.")
			return
		items = self.repo.search_room_messages(room, query, limit)
		await self.send_json(session.websocket, {"type": "search_results", "room": room, "query": query, "items": items})

	def _touch_activity(self, session: ClientSession) -> None:
		session.last_active = asyncio.get_event_loop().time()
		self.repo.touch_user(session.username)

	async def _presence_watcher(self) -> None:
		while True:
			await asyncio.sleep(10)
			now = asyncio.get_event_loop().time()
			changed = False
			for session in list(self.sessions_by_ws.values()):
				idle_seconds = now - session.last_active
				if idle_seconds >= self.away_after_seconds and session.status == "online":
					session.status = "away"
					changed = True
			if changed:
				await self._broadcast_presence()

	async def _handle_authenticated(self, session: ClientSession, payload: dict[str, Any]) -> None:
		action = str(payload.get("action", "")).strip()
		self._touch_activity(session)
		await self._set_presence(session, "online")

		if action == "join":
			await self._join_room(session, str(payload.get("room", "")))
			return
		if action == "room_message":
			await self._send_room_message(session, str(payload.get("room", "")), str(payload.get("message", "")))
			return
		if action == "dm":
			await self._send_dm(session, str(payload.get("to", "")), str(payload.get("message", "")))
			return
		if action == "typing":
			await self._send_typing(session, str(payload.get("room", "")), bool(payload.get("is_typing", False)))
			return
		if action == "set_presence":
			await self._set_presence(session, str(payload.get("status", "")))
			return
		if action == "history":
			await self._send_history(session, payload)
			return
		if action == "search":
			await self._send_search(session, payload)
			return
		if action == "list_users":
			await self.send_json(session.websocket, {"type": "presence", "users": self._presence_snapshot()})
			return
		await self.send_error(session.websocket, f"Unsupported action: {action}")

	async def _handle_connection(self, websocket: WebSocketServerProtocol) -> None:
		session: Optional[ClientSession] = None
		try:
			async for raw_message in websocket:
				try:
					payload = json.loads(raw_message)
				except json.JSONDecodeError:
					await self.send_error(websocket, "Invalid JSON payload.")
					continue

				action = str(payload.get("action", "")).strip()
				if session is None:
					if action != "auth":
						await self.send_error(websocket, "Authenticate first with action=auth.")
						continue
					session = await self._register(websocket, str(payload.get("username", "")))
					continue

				await self._handle_authenticated(session, payload)

		except websockets.ConnectionClosed:
			pass
		except Exception as exc:
			log_error(f"Unhandled connection error: {type(exc).__name__}: {exc}")
		finally:
			if session:
				await self._unregister(websocket)

	async def run(self) -> None:
		watcher_task = asyncio.create_task(self._presence_watcher())
		try:
			async with websockets.serve(self._handle_connection, self.host, self.port):
				log_info(f"Chat server started on ws://{self.host}:{self.port}")
				await asyncio.Future()
		finally:
			watcher_task.cancel()
			with contextlib.suppress(asyncio.CancelledError):
				await watcher_task


def build_parser() -> argparse.ArgumentParser:
	parser = argparse.ArgumentParser(description="Real-time multi-room chat server")
	parser.add_argument("--host", default="0.0.0.0")
	parser.add_argument("--port", type=int, default=8765)
	parser.add_argument("--db", default="data/chat.db")
	parser.add_argument("--away-after", type=int, default=90, help="Mark user away after N idle seconds")
	return parser


def main() -> None:
	args = build_parser().parse_args()
	server = ChatServer(host=args.host, port=args.port, db_path=args.db, away_after_seconds=args.away_after)
	asyncio.run(server.run())


if __name__ == "__main__":
	main()
