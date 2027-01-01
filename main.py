import asyncio
import json
import random
import re
import time
import uuid
from collections import deque
from contextlib import asynccontextmanager
from fastapi import FastAPI, WebSocket, WebSocketDisconnect, Query
from fastapi.responses import FileResponse
from fastapi.staticfiles import StaticFiles

MESSAGE_TTL_SECONDS = 24 * 60 * 60
MAX_USERS_PER_ROOM = 500
MAX_MESSAGE_LENGTH = 500
MAX_HISTORY_PER_ROOM = 2000
RATE_LIMIT_COUNT = 5
RATE_LIMIT_WINDOW = 3.0
ALLOWED_STICKERS = {"w", "h", "f", "l", "c", "g", "p", "z"}
ALLOWED_REACTIONS = {"👍", "❤️", "😂", "🔥", "😮", "🙏"}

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
    def __init__(self):
        self.rooms: dict[str, dict] = {}
        self.rate_tracker: dict[WebSocket, deque[float]] = {}
        self.typing_tracker: dict[WebSocket, float] = {}

    def _ensure_room(self, room_id: str) -> dict:
        if room_id not in self.rooms:
            self.rooms[room_id] = {
                "users": {},
                "history": deque(maxlen=MAX_HISTORY_PER_ROOM),
                "by_id": {},
            }
        return self.rooms[room_id]

    def _prune_expired_messages(self, room: dict):
        now = time.time()
        history = room["history"]
        while history and (now - history[0]["ts"]) >= MESSAGE_TTL_SECONDS:
            expired = history.popleft()
            room["by_id"].pop(expired.get("id"), None)

    async def connect(self, room_id: str, websocket: WebSocket, custom_alias: str | None) -> str | None:
        await websocket.accept()
        room = self._ensure_room(room_id)

        if len(room["users"]) >= MAX_USERS_PER_ROOM:
            await websocket.send_json({"t": "sys", "m": "This room is full (500 users max)."})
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
        self.typing_tracker.pop(websocket, None)
        room = self.rooms.get(room_id)
        if not room:
            return None
        return room["users"].pop(websocket, None)

    def rename_user(self, room_id: str, websocket: WebSocket, requested: str | None) -> str | None:
        room = self.rooms.get(room_id)
        if not room or websocket not in room["users"]:
            return None
        alias = sanitize_alias(requested)
        existing = {a for ws, a in room["users"].items() if ws is not websocket}
        base = alias
        while alias in existing:
            alias = f"{base}{random.randint(10, 99)}"
        room["users"][websocket] = alias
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

    def can_emit_typing(self, websocket: WebSocket) -> bool:
        now = time.time()
        last = self.typing_tracker.get(websocket, 0.0)
        if now - last < 1.0:
            return False
        self.typing_tracker[websocket] = now
        return True

    def get_users(self, room_id: str) -> list[str]:
        room = self.rooms.get(room_id)
        return list(room["users"].values()) if room else []

    def get_history(self, room_id: str) -> list[dict]:
        room = self.rooms.get(room_id)
        if not room:
            return []
        self._prune_expired_messages(room)
        return list(room["history"])

    def add_history(self, room_id: str, item: dict):
        room = self.rooms.get(room_id)
        if not room:
            return
        if len(room["history"]) == room["history"].maxlen and room["history"]:
            evicted = room["history"][0]
            room["by_id"].pop(evicted.get("id"), None)
        room["history"].append(item)
        room["by_id"][item["id"]] = item

    def toggle_reaction(self, room_id: str, msg_id: str, emoji: str, alias: str) -> dict | None:
        if emoji not in ALLOWED_REACTIONS:
            return None
        room = self.rooms.get(room_id)
        if not room:
            return None
        item = room["by_id"].get(msg_id)
        if not item:
            return None
        rx = item.setdefault("rx", {})
        voters = rx.setdefault(emoji, [])
        if alias in voters:
            voters.remove(alias)
            if not voters:
                rx.pop(emoji, None)
        else:
            voters.append(alias)
        return rx

    async def broadcast(self, room_id: str, payload: dict):
        room = self.rooms.get(room_id)
        if not room:
            return
        for connection in list(room["users"].keys()):
            try:
                await connection.send_json(payload)
            except Exception:
                self.disconnect(room_id, connection)

    async def cleanup_expired_messages(self):
        while True:
            await asyncio.sleep(60)
            for room in list(self.rooms.values()):
                self._prune_expired_messages(room)


manager = RoomManager()


@asynccontextmanager
async def lifespan(app: FastAPI):
    cleanup_task = asyncio.create_task(manager.cleanup_expired_messages())
    yield
    cleanup_task.cancel()


app = FastAPI(lifespan=lifespan)
app.mount("/static", StaticFiles(directory="static"), name="static")


@app.get("/health")
async def health_check():
    return {"status": "ok"}


@app.get("/")
async def get_landing():
    return FileResponse("static/home.html")


@app.get("/room/{room_id}")
async def get_room(room_id: str):
    return FileResponse("static/index.html")


def sanitize_reply(rep) -> dict | None:
    if not isinstance(rep, dict):
        return None
    a = sanitize_alias(str(rep.get("a", "")))
    m = str(rep.get("m", "")).strip()[:70]
    if not m:
        return None
    return {"a": a, "m": m}


@app.websocket("/ws/{room_id}")
async def websocket_endpoint(
    websocket: WebSocket,
    room_id: str,
    alias: str | None = Query(default=None),
):
    safe_room = sanitize_room(room_id)
    user_alias = await manager.connect(safe_room, websocket, alias)
    if not user_alias:
        return

    users = manager.get_users(safe_room)
    await websocket.send_json({
        "t": "ok",
        "a": user_alias,
        "room": safe_room,
        "u": users,
        "h": manager.get_history(safe_room),
    })

    await manager.broadcast(safe_room, {
        "t": "sys",
        "m": f"{user_alias} joined the room",
        "u": manager.get_users(safe_room),
    })

    try:
        while True:
            raw = await websocket.receive_text()
            try:
                payload = json.loads(raw)
            except json.JSONDecodeError:
                payload = {"t": "msg", "m": raw}

            if not isinstance(payload, dict):
                continue

            kind = payload.get("t")

            if kind == "typing":
                if manager.can_emit_typing(websocket):
                    await manager.broadcast(safe_room, {"t": "typ", "a": user_alias})
                continue

            if kind == "rename":
                updated = manager.rename_user(safe_room, websocket, payload.get("a"))
                if updated:
                    old = user_alias
                    user_alias = updated
                    await websocket.send_json({"t": "ren", "a": user_alias})
                    await manager.broadcast(safe_room, {
                        "t": "sys",
                        "m": f"{old} is now {user_alias}",
                        "u": manager.get_users(safe_room),
                    })
                continue

            if kind == "rx":
                msg_id = str(payload.get("id", ""))
                emoji = str(payload.get("x", ""))
                rx = manager.toggle_reaction(safe_room, msg_id, emoji, user_alias)
                if rx is not None:
                    await manager.broadcast(safe_room, {"t": "rx", "id": msg_id, "rx": rx})
                continue

            if kind == "stk":
                code = str(payload.get("s", ""))
                if code not in ALLOWED_STICKERS:
                    continue
                if manager.is_rate_limited(websocket):
                    await websocket.send_json({"t": "sys", "m": "Slow down! You're sending messages too quickly."})
                    continue
                item = {
                    "t": "stk",
                    "id": uuid.uuid4().hex[:12],
                    "a": user_alias,
                    "s": code,
                    "ts": time.time(),
                    "rx": {},
                }
                rep = sanitize_reply(payload.get("rep"))
                if rep:
                    item["rep"] = rep
                manager.add_history(safe_room, item)
                await manager.broadcast(safe_room, item)
                continue

            if kind == "msg":
                text = str(payload.get("m", "")).strip()
                if not text:
                    continue
                if len(text) > MAX_MESSAGE_LENGTH:
                    await websocket.send_json({
                        "t": "sys",
                        "m": f"Message too long (max {MAX_MESSAGE_LENGTH} characters).",
                    })
                    continue
                if manager.is_rate_limited(websocket):
                    await websocket.send_json({"t": "sys", "m": "Slow down! You're sending messages too quickly."})
                    continue
                item = {
                    "t": "msg",
                    "id": uuid.uuid4().hex[:12],
                    "a": user_alias,
                    "m": text,
                    "ts": time.time(),
                    "rx": {},
                }
                rep = sanitize_reply(payload.get("rep"))
                if rep:
                    item["rep"] = rep
                manager.add_history(safe_room, item)
                await manager.broadcast(safe_room, item)

    except WebSocketDisconnect:
        left_alias = manager.disconnect(safe_room, websocket)
        if left_alias:
            await manager.broadcast(safe_room, {
                "t": "sys",
                "m": f"{left_alias} left the room",
                "u": manager.get_users(safe_room),
            })