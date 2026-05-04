"""
Real-Time Multi-Room Chat Server using WebSockets
Features: rooms, DMs, typing indicators, presence tracking, SQLite persistence
"""

import asyncio
import json
import logging
import sqlite3
import traceback
import uuid
from datetime import datetime, timezone
from typing import Dict, Optional, Set

import websockets
from websockets import ConnectionClosed

# ── Logging ──────────────────────────────────────────────────────────────────
logging.basicConfig(level=logging.INFO, format="[%(levelname)s] %(message)s")
log = logging.getLogger("chat")

# ── Database ──────────────────────────────────────────────────────────────────
DB_PATH = "chat_history.db"


def init_db():
    conn = sqlite3.connect(DB_PATH)
    conn.executescript("""
        CREATE TABLE IF NOT EXISTS messages (
            id        INTEGER PRIMARY KEY AUTOINCREMENT,
            ts        TEXT NOT NULL,
            room      TEXT,
            sender    TEXT NOT NULL,
            recipient TEXT,
            content   TEXT NOT NULL,
            msg_type  TEXT NOT NULL DEFAULT 'room'
        );
        CREATE INDEX IF NOT EXISTS idx_room ON messages(room);
        CREATE INDEX IF NOT EXISTS idx_dm   ON messages(sender, recipient);
    """)
    conn.commit()
    conn.close()


def now_ts() -> str:
    return datetime.now(timezone.utc).strftime("%H:%M:%S")


def now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


def save_message(sender, content, room=None, recipient=None, msg_type="room"):
    conn = sqlite3.connect(DB_PATH)
    conn.execute(
        "INSERT INTO messages (ts,room,sender,recipient,content,msg_type) VALUES (?,?,?,?,?,?)",
        (now_iso(), room, sender, recipient, content, msg_type),
    )
    conn.commit()
    conn.close()


def load_room_history(room: str, limit: int = 50) -> list:
    conn = sqlite3.connect(DB_PATH)
    rows = conn.execute(
        "SELECT ts, sender, content FROM messages "
        "WHERE room=? AND msg_type='room' ORDER BY id DESC LIMIT ?",
        (room, limit),
    ).fetchall()
    conn.close()
    return [{"ts": r[0][11:19], "sender": r[1], "content": r[2]} for r in reversed(rows)]


def search_messages(query: str, room: Optional[str] = None) -> list:
    conn = sqlite3.connect(DB_PATH)
    if room:
        rows = conn.execute(
            "SELECT ts, sender, content, room FROM messages "
            "WHERE room=? AND content LIKE ? ORDER BY id DESC LIMIT 20",
            (room, f"%{query}%"),
        ).fetchall()
    else:
        rows = conn.execute(
            "SELECT ts, sender, content, room FROM messages "
            "WHERE content LIKE ? ORDER BY id DESC LIMIT 20",
            (f"%{query}%",),
        ).fetchall()
    conn.close()
    return [{"ts": r[0][11:19], "sender": r[1], "content": r[2], "room": r[3]} for r in rows]


# ── Shared state ──────────────────────────────────────────────────────────────
connected: Dict[str, object]        = {}
sessions:  Dict[str, str]           = {}
presence:  Dict[str, str]           = {}
rooms:     Dict[str, Set[str]]      = {}
typing:    Dict[str, Optional[str]] = {}


# ── Network helpers ───────────────────────────────────────────────────────────
async def safe_send(ws, payload: dict):
    """Send JSON; log and swallow any error."""
    try:
        await ws.send(json.dumps(payload))
    except ConnectionClosed:
        pass  # normal — client disconnected
    except Exception as e:
        log.warning("safe_send error: %s", e)


async def broadcast_room(room: str, payload: dict, exclude: Optional[str] = None):
    for uname in list(rooms.get(room, [])):
        if uname == exclude:
            continue
        ws = connected.get(uname)
        if ws is not None:
            await safe_send(ws, payload)


async def broadcast_all(payload: dict):
    for ws in list(connected.values()):
        await safe_send(ws, payload)


async def push_presence():
    await broadcast_all({"type": "presence", "users": dict(presence)})


async def push_room_members(room: str):
    members = list(rooms.get(room, []))
    await broadcast_room(room, {"type": "room_members", "room": room, "members": members})


# ── Message handlers ──────────────────────────────────────────────────────────
async def handle_join(username: str, ws, room_name: str):
    room = room_name.lstrip("#")
    rooms.setdefault(room, set()).add(username)
    log.info("%s joined room #%s", username, room)
    history = load_room_history(room)
    await safe_send(ws, {"type": "history", "room": room, "messages": history})
    await broadcast_room(
        room,
        {"type": "system", "room": room,
         "content": f"{username} joined #{room}", "ts": now_ts()},
    )
    await push_room_members(room)


async def handle_leave(username: str, room_name: str):
    room = room_name.lstrip("#")
    rooms.get(room, set()).discard(username)
    log.info("%s left room #%s", username, room)
    await broadcast_room(
        room,
        {"type": "system", "room": room,
         "content": f"{username} left #{room}", "ts": now_ts()},
    )
    await push_room_members(room)


async def handle_message(username: str, room_name: str, content: str):
    room = room_name.lstrip("#")
    content = content.strip()
    if not content:
        return

    if content.startswith("/search "):
        query = content[8:].strip()
        results = search_messages(query, room)
        ws = connected.get(username)
        if ws:
            await safe_send(ws, {"type": "search_results", "query": query, "results": results})
        return

    t = now_ts()
    save_message(username, content, room=room, msg_type="room")
    payload = {"type": "message", "room": room, "sender": username, "content": content, "ts": t}
    await broadcast_room(room, payload)
    log.info("[#%s] %s: %s", room, username, content[:60])


async def handle_dm(username: str, recipient: str, content: str):
    content = content.strip()
    if not recipient or not content:
        return
    t = now_ts()
    save_message(username, content, recipient=recipient, msg_type="dm")
    payload = {"type": "dm", "from": username, "to": recipient, "content": content, "ts": t}
    log.info("[DM] %s -> %s: %s", username, recipient, content[:60])
    for target in (recipient, username):
        ws = connected.get(target)
        if ws:
            await safe_send(ws, payload)


async def handle_typing(username: str, room_name: str, is_typing: bool):
    room = room_name.lstrip("#")
    typing[username] = room if is_typing else None
    payload = {"type": "typing", "room": room, "user": username, "typing": is_typing}
    await broadcast_room(room, payload, exclude=username)


async def handle_presence_change(username: str, status: str):
    if status not in ("online", "away", "offline"):
        status = "online"
    presence[username] = status
    log.info("%s -> %s", username, status)
    await push_presence()


# ── Dispatch ──────────────────────────────────────────────────────────────────
async def dispatch(username: str, ws, data: dict):
    t = data.get("type")
    if t == "join":
        await handle_join(username, ws, data.get("room", "general"))
    elif t == "leave":
        await handle_leave(username, data.get("room", "general"))
    elif t == "message":
        await handle_message(username, data.get("room", "general"), data.get("content", ""))
    elif t == "dm":
        await handle_dm(username, data.get("to", ""), data.get("content", ""))
    elif t == "typing":
        await handle_typing(username, data.get("room", "general"), bool(data.get("typing")))
    elif t == "presence":
        await handle_presence_change(username, data.get("status", "online"))
    else:
        log.warning("Unknown message type '%s' from %s", t, username)


# ── Connection lifecycle ──────────────────────────────────────────────────────
async def handler(ws):
    username = None
    try:
        # Handshake
        try:
            raw = await asyncio.wait_for(ws.recv(), timeout=10)
            data = json.loads(raw)
        except asyncio.TimeoutError:
            await ws.close(1008, "Handshake timeout")
            return
        except json.JSONDecodeError:
            await ws.close(1008, "Invalid JSON")
            return

        if data.get("type") != "connect":
            await ws.close(1008, "Expected connect handshake")
            return

        username = (data.get("username") or "").strip()
        if not username or username in connected:
            await safe_send(ws, {"type": "error", "content": "Username taken or invalid"})
            await ws.close()
            return

        # Register
        session_id = uuid.uuid4().hex[:6]
        connected[username] = ws
        sessions[username]  = session_id
        presence[username]  = "online"
        typing[username]    = None
        log.info('User "%s" connected (session: %s)', username, session_id)

        await safe_send(ws, {
            "type": "connected", "username": username,
            "session": session_id, "rooms": list(rooms.keys()),
        })
        await push_presence()
        await handle_join(username, ws, "general")

        # Message loop — ConnectionClosed exits loop naturally; all other
        # exceptions are caught per-message so one bad message can't drop the connection
        async for raw in ws:
            try:
                data = json.loads(raw)
            except json.JSONDecodeError:
                log.warning("Bad JSON from %s", username)
                continue

            try:
                await dispatch(username, ws, data)
            except ConnectionClosed:
                log.info('"%s" closed during dispatch', username)
                return   # exit handler cleanly, finally still runs
            except Exception:
                log.error("Dispatch error (user=%s type=%s):\n%s",
                          username, data.get("type"), traceback.format_exc())
                # keep the loop going — don't disconnect on handler error

    except ConnectionClosed:
        pass  # clean disconnect
    except Exception:
        log.error("Fatal error (user=%s):\n%s", username, traceback.format_exc())
    finally:
        if username:
            # Remove from connected FIRST before any awaits
            connected.pop(username, None)
            sessions.pop(username, None)
            typing.pop(username, None)
            presence[username] = "offline"
            log.info('User "%s" disconnected', username)

            for room, members in list(rooms.items()):
                if username in members:
                    members.discard(username)
                    await broadcast_room(
                        room,
                        {"type": "system", "room": room,
                         "content": f"{username} disconnected", "ts": now_ts()},
                    )
                    await push_room_members(room)

            await push_presence()


# ── Entry point ───────────────────────────────────────────────────────────────
async def main():
    init_db()
    host, port = "0.0.0.0", 8765
    log.info("Chat server started on ws://%s:%s", host, port)
    async with websockets.serve(handler, host, port):
        await asyncio.Future()


if __name__ == "__main__":
    asyncio.run(main())
