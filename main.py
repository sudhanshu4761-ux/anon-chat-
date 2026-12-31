import asyncio
import random
import re
import time
from collections import deque
from contextlib import asynccontextmanager
from fastapi import FastAPI, WebSocket, WebSocketDisconnect, Query
from fastapi.responses import FileResponse
from fastapi.staticfiles import StaticFiles

ROOM_TTL_SECONDS = 24 * 60 * 60  # 24 hours
MAX_USERS_PER_ROOM = 500
MAX_MESSAGE_LENGTH = 500
MAX_HISTORY_PER_ROOM = 200       # keep last 200 messages per room in RAM
RATE_LIMIT_COUNT = 5             # max messages...
RATE_LIMIT_WINDOW = 3.0          # ...per 3 seconds

ADJECTIVES = ["Quiet", "Cosmic", "Neon", "Swift", "Mint", "Cobalt", "Velvet", "Solar"]
NOUNS = ["Panda", "Fox", "Comet", "Owl", "Tiger", "Spark", "Raven", "Otter"]

def generate_alias() -> str:
    return f"{random.choice(ADJECTIVES)}{random.choice(NOUNS)}{random.randint(10, 99)}"

def sanitize_room(room_id: str) -> str:
    cleaned = re.sub(r"[^a-zA-Z0-9_-]", "-", room_id.strip().lower())
    return cleaned[:40] or "global"

def sanitize_alias(name: str | None) -> str:
    if not name:
        return generate_alias()
    cleaned = re.sub(r"[^a-zA-Z0-9_-]", "", name.strip())
    return cleaned[:20] if cleaned else generate_alias()


class RoomManager:
    """Manages isolated rooms with 24-hour auto-expiry, in-memory history, and rate limiting."""
    def __init__(self):
        # { room_id: { "created_at": float, "users": { ws: alias }, "history": deque(...) } }
        self.rooms: dict[str, dict] = {}
        self.rate_tracker: dict[WebSocket, deque[float]] = {}

    def _ensure_room(self, room_id: str) -> dict:
        if room_id not in self.rooms:
            self.rooms[room_id] = {
                "created_at": time.time(),
                "users": {},
                "history": deque(maxlen=MAX_HISTORY_PER_ROOM)
            }
        return self.rooms[room_id]

    async def connect(self, room_id: str, websocket: WebSocket, custom_alias: str | None) -> str | None:
        await websocket.accept()
        room = self._ensure_room(room_id)

        if len(room["users"]) >= MAX_USERS_PER_ROOM:
            await websocket.send_json({
                "type": "system",
                "text": "This room is full (500 users max)."
            })
            await websocket.close(code=1008)
            return None

        alias = sanitize_alias(custom_alias)
        existing = set(room["users"].values())
        base_alias = alias
        while alias in existing:
            alias = f"{base_alias}{random.randint(10, 99)}"

        room["users"][websocket] = alias
        self.rate_tracker[websocket] = deque()
        return alias

    def disconnect(self, room_id: str, websocket: WebSocket) -> str | None:
        self.rate_tracker.pop(websocket, None)
        room = self.rooms.get(room_id)
        if not room:
            return None
        alias = room["users"].pop(websocket, None)
        # Keep the room alive in memory until its 24h TTL expires so history survives refreshes
        return alias

    def is_rate_limited(self, websocket: WebSocket) -> bool:
        now = time.time()
        timestamps = self.rate_tracker.setdefault(websocket, deque())
        while timestamps and now - timestamps[0] > RATE_LIMIT_WINDOW:
            timestamps.popleft()
        if len(timestamps) >= RATE_LIMIT_COUNT:
            return True
        timestamps.append(now)
        return False

    def get_users(self, room_id: str) -> list[str]:
        room = self.rooms.get(room_id)
        return list(room["users"].values()) if room else []

    def get_history(self, room_id: str) -> list[dict]:
        room = self.rooms.get(room_id)
        return list(room["history"]) if room else []

    def add_history(self, room_id: str, message: dict):
        room = self.rooms.get(room_id)
        if room:
            room["history"].append(message)

    def get_expires_at(self, room_id: str) -> float:
        room = self.rooms.get(room_id)
        return (room["created_at"] + ROOM_TTL_SECONDS) if room else (time.time() + ROOM_TTL_SECONDS)

    async def broadcast(self, room_id: str, message: dict):
        room = self.rooms.get(room_id)
        if not room:
            return
        for connection in list(room["users"].keys()):
            try:
                await connection.send_json(message)
            except Exception:
                self.disconnect(room_id, connection)

    async def cleanup_expired_rooms(self):
        """Background loop that clears any room older than 24 hours."""
        while True:
            await asyncio.sleep(60)
            now = time.time()
            for room_id in list(self.rooms.keys()):
                room = self.rooms.get(room_id)
                if room and (now - room["created_at"]) >= ROOM_TTL_SECONDS:
                    for ws in list(room["users"].keys()):
                        try:
                            await ws.send_json({
                                "type": "system",
                                "text": "This room has expired after 24 hours and been cleared."
                            })
                            await ws.close(code=1000)
                        except Exception:
                            pass
                        self.rate_tracker.pop(ws, None)
                    self.rooms.pop(room_id, None)


manager = RoomManager()


@asynccontextmanager
async def lifespan(app: FastAPI):
    cleanup_task = asyncio.create_task(manager.cleanup_expired_rooms())
    yield
    cleanup_task.cancel()


app = FastAPI(lifespan=lifespan)
app.mount("/static", StaticFiles(directory="static"), name="static")


@app.get("/")
async def get_landing():
    return FileResponse("static/home.html")


@app.get("/room/{room_id}")
async def get_room(room_id: str):
    return FileResponse("static/index.html")


@app.websocket("/ws/{room_id}")
async def websocket_endpoint(
    websocket: WebSocket,
    room_id: str,
    alias: str | None = Query(default=None)
):
    safe_room = sanitize_room(room_id)
    user_alias = await manager.connect(safe_room, websocket, alias)
    if not user_alias:
        return

    # Send welcome + existing chat history so refreshes don't wipe the screen
    await websocket.send_json({
        "type": "welcome",
        "alias": user_alias,
        "room": safe_room,
        "users": manager.get_users(safe_room),
        "expires_at": manager.get_expires_at(safe_room),
        "history": manager.get_history(safe_room)
    })

    await manager.broadcast(safe_room, {
        "type": "system",
        "text": f"{user_alias} joined the room",
        "users": manager.get_users(safe_room)
    })

    try:
        while True:
            data = await websocket.receive_text()
            text = data.strip()
            if not text:
                continue

            if len(text) > MAX_MESSAGE_LENGTH:
                await websocket.send_json({
                    "type": "system",
                    "text": f"Message too long (max {MAX_MESSAGE_LENGTH} characters)."
                })
                continue

            if manager.is_rate_limited(websocket):
                await websocket.send_json({
                    "type": "system",
                    "text": "Slow down! You're sending messages too quickly."
                })
                continue

            msg = {
                "type": "chat",
                "alias": user_alias,
                "text": text
            }
            manager.add_history(safe_room, msg)
            await manager.broadcast(safe_room, msg)
    except WebSocketDisconnect:
        left_alias = manager.disconnect(safe_room, websocket)
        if left_alias:
            await manager.broadcast(safe_room, {
                "type": "system",
                "text": f"{left_alias} left the room",
                "users": manager.get_users(safe_room)
            })