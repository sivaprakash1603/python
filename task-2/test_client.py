#!/usr/bin/env python3
"""
Simple WebSocket chat client for testing the server.
Usage: python test_client.py --username alice --server-url ws://localhost:8765
"""

import argparse
import asyncio
import json
import sys
from typing import Any

import websockets


class ChatClient:
	def __init__(self, server_url: str, username: str) -> None:
		self.server_url = server_url
		self.username = username
		self.websocket = None
		self.session_id = None

	async def _recv_json_until(self, *, expected_type: str, timeout: float) -> dict[str, Any]:
		if not self.websocket:
			raise RuntimeError("WebSocket is not connected")

		deadline = asyncio.get_running_loop().time() + timeout
		while True:
			remaining = deadline - asyncio.get_running_loop().time()
			if remaining <= 0:
				raise asyncio.TimeoutError(f"Timeout waiting for {expected_type}")
			raw = await asyncio.wait_for(self.websocket.recv(), timeout=remaining)
			try:
				payload = json.loads(raw)
			except json.JSONDecodeError:
				print(f"[SERVER] Invalid JSON: {raw}")
				continue

			msg_type = payload.get("type")
			if msg_type == expected_type:
				return payload

			# Drain/print asynchronous events (presence/messages/typing/etc.)
			print(f"[CLIENT] Ignoring async event before {expected_type}: {payload}")

	async def connect(self) -> bool:
		try:
			self.websocket = await websockets.connect(self.server_url)
			print(f"[CLIENT] Connected to {self.server_url}")
			
			# Authenticate
			auth_msg = {"action": "auth", "username": self.username}
			await self.websocket.send(json.dumps(auth_msg))
			print(f"[CLIENT] Sent auth: {auth_msg}")
			
			payload = await self._recv_json_until(expected_type="welcome", timeout=5.0)
			print(f"[CLIENT] Received: {payload}")
			self.session_id = payload.get("session")
			print(f"[CLIENT] Authenticated! Session: {self.session_id}")
			return True
				
		except Exception as e:
			print(f"[CLIENT ERROR] Failed to connect: {type(e).__name__}: {e}")
			return False

	async def join_room(self, room: str) -> bool:
		try:
			join_msg = {"action": "join", "room": room}
			await self.websocket.send(json.dumps(join_msg))
			print(f"[CLIENT] Sent join: {join_msg}")
			
			payload = await self._recv_json_until(expected_type="room_joined", timeout=5.0)
			members = payload.get("members", [])
			history = payload.get("history", [])
			print(f"[CLIENT] Joined room #{room} ({len(members)} members, {len(history)} messages)")
			return True
				
		except asyncio.TimeoutError:
			print("[CLIENT ERROR] Timeout waiting for room_joined")
			return False
		except Exception as e:
			print(f"[CLIENT ERROR] Failed to join room: {type(e).__name__}: {e}")
			return False

	async def send_message(self, room: str, message: str) -> bool:
		try:
			msg = {"action": "room_message", "room": room, "message": message}
			await self.websocket.send(json.dumps(msg))
			print(f"[CLIENT] Sent message to #{room}: {message}")
			return True
			
		except Exception as e:
			print(f"[CLIENT ERROR] Failed to send message: {type(e).__name__}: {e}")
			return False

	async def listen_messages(self) -> None:
		try:
			async for message in self.websocket:
				try:
					payload = json.loads(message)
					msg_type = payload.get("type", "unknown")
					if msg_type == "presence":
						print(f"[SERVER] Presence: {list(payload.get('users', {}).keys())}")
					elif msg_type == "message":
						print(f"[SERVER] [{payload.get('from')}]: {payload.get('body')}")
					elif msg_type == "typing":
						if payload.get('is_typing'):
							print(f"[SERVER] {payload.get('from')} is typing...")
					else:
						print(f"[SERVER] {msg_type}: {str(payload)[:100]}")
				except json.JSONDecodeError:
					print(f"[SERVER] Invalid JSON: {message}")
		except websockets.ConnectionClosed:
			print("[CLIENT] Connection closed by server.")
		except asyncio.CancelledError:
			pass
		except Exception as e:
			print(f"[CLIENT ERROR] Listen error: {type(e).__name__}: {e}")

	async def disconnect(self) -> None:
		if self.websocket:
			await self.websocket.close()
			print("[CLIENT] Disconnected.")


async def main() -> None:
	parser = argparse.ArgumentParser(description="Chat client for testing")
	parser.add_argument("--username", default="testuser")
	parser.add_argument("--server-url", default="ws://localhost:8765")
	parser.add_argument("--room", default="general")
	args = parser.parse_args()

	client = ChatClient(args.server_url, args.username)

	if not await client.connect():
		print("[ERROR] Failed to connect.")
		sys.exit(1)

	if not await client.join_room(args.room):
		print("[ERROR] Failed to join room.")
		await client.disconnect()
		sys.exit(1)

	print(f"[CLIENT] Successfully joined #{args.room}!")

	# Start listening in background
	listen_task = asyncio.create_task(client.listen_messages())

	try:
		# Send a test message
		await asyncio.sleep(1)
		await client.send_message(args.room, "Hello from test client!")

		# Keep listening for a bit
		await asyncio.sleep(3)

	except KeyboardInterrupt:
		print("\n[CLIENT] Interrupted.")
	finally:
		listen_task.cancel()
		await client.disconnect()


if __name__ == "__main__":
	asyncio.run(main())
