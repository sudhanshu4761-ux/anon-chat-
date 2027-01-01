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
MAX_HISTORY_PER_ROOM = 1500
RATE_LIMIT_COUNT = 6
RATE_LIMIT_WINDOW = 3.0

VALID_STICKERS = {"w", "h", "f", "l", "c", "g", "p", "z"}
VALID_REACTIONS = {"👍", "❤️", "😂", "🔥", "😮", "🙏"}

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
        # room_id -> {"users": {ws: alias}, "history": deque[dict], "index": {id: dict}}
        self.rooms: dict[str, dict] = {}
        self.rate_tracker: dict[WebSocket, deque[float]] = {}

    def _ensure_room(self, room_id: str) -> dict:
        if room_id not in self.rooms:
            self.rooms[room_id] = {
                "users": {},
                "history": deque(maxlen=MAX_HISTORY_PER_ROOM),
                "index": {},
            }
        return self.rooms[room_id]

    def _prune_expired(self, room: dict):
        now = int(time.time())
        history = room["history"]
        index = room["index"]
        while history and (now - history[0]["ts"]) >= MESSAGE_TTL_SECONDS:
            old = history.popleft()
            index.pop(old.get("id"), None)

    async def connect(self, room_id: str, websocket: WebSocket, custom_alias: str | None) -> str | None:
        await websocket.accept()
        room = self._ensure_room(room_id)

        if len(room["users"]) >= MAX_USERS_PER_ROOM:
            await websocket.send_json({"t": "sys", "m": "Room full (500 max)."})
            await websocket.close(code=1008)
            return None

        alias = sanitize_alias(custom_alias)
        existing = set(room["users"].values())
        base = alias
        while alias in existing:
            alias = f"{base[:16]}{random.randint(10, 99)}"

        room["users"][websocket] = alias
        self.rate_tracker[websocket] = deque()
        return alias

    def disconnect(self, room_id: str, websocket: WebSocket) -> str | None:
        self.rate_tracker.pop(websocket, None)
        room = self.rooms.get(room_id)
        if not room:
            return None
        return room["users"].pop(websocket, None)

    def rename_user(self, room_id: str, websocket: WebSocket, raw_name: str) -> tuple[str | None, str | None]:
        room = self.rooms.get(room_id)
        if not room or websocket not in room["users"]:
            return None, None

        old_alias = room["users"][websocket]
        cleaned = sanitize_alias(raw_name)
        if cleaned == old_alias:
            return old_alias, old_alias

        existing = {a for ws, a in room["users"].items() if ws != websocket}
        candidate = cleaned
        while candidate in existing:
            candidate = f"{cleaned[:16]}{random.randint(10, 99)}"

        room["users"][websocket] = candidate
        return old_alias, candidate

    def is_rate_limited(self, websocket: WebSocket) -> bool:
        now = time.time()
        q = self.rate_tracker.setdefault(websocket, deque())
        while q and now - q[0] > RATE_LIMIT_WINDOW:
            q.popleft()
        if len(q) >= RATE_LIMIT_COUNT:
            return True
        q.append(now)
        return False

    def users(self, room_id: str) -> list[str]:
        room = self.rooms.get(room_id)
        return list(room["users"].values()) if room else []

    def history(self, room_id: str) -> list[dict]:
        room = self.rooms.get(room_id)
        if not room:
            return []
        self._prune_expired(room)
        return list(room["history"])

    def add_msg(self, room_id: str, msg: dict):
        room = self.rooms.get(room_id)
        if not room:
            return
        if len(room["history"]) == room["history"].maxlen:
            evicted = room["history"][0]
            room["index"].pop(evicted.get("id"), None)
        room["history"].append(msg)
        room["index"][msg["id"]] = msg

    def toggle_reaction(self, room_id: str, msg_id: str, alias: str, emoji: str) -> dict | None:
        room = self.rooms.get(room_id)
        if not room or emoji not in VALID_REACTIONS:
            return None
        msg = room["index"].get(msg_id)
        if not msg:
            return None

        rx = msg.setdefault("rx", {})
        voters = rx.setdefault(emoji, [])
        if alias in voters:
            voters.remove(alias)
            if not voters:
                rx.pop(emoji, None)
        else:
            voters.append(alias)
        return rx

    async def broadcast(self, room_id: str, payload: dict, exclude: WebSocket | None = None):
        room = self.rooms.get(room_id)
        if not room:
            return
        for ws in list(room["users"].keys()):
            if ws is exclude:
                continue
            try:
                await ws.send_json(payload)
            except Exception:
                self.disconnect(room_id, ws)

    async def cleanup_loop(self):
        while True:
            await asyncio.sleep(60)
            for room in list(self.rooms.values()):
                self._prune_expired(room)


manager = RoomManager()


@asynccontextmanager
async def lifespan(app: FastAPI):
    task = asyncio.create_task(manager.cleanup_loop())
    yield
    task.cancel()


app = FastAPI(lifespan=lifespan)
app.mount("/static", StaticFiles(directory="static"), name="static")


@app.get("/health")
async def health():
    return {"status": "ok"}


@app.get("/")
async def landing():
    return FileResponse("static/home.html")


@app.get("/room/{room_id}")
async def room_page(room_id: str):
    return FileResponse("static/index.html")


@app.websocket("/ws/{room_id}")
async def ws_endpoint(
    websocket: WebSocket,
    room_id: str,
    alias: str | None = Query(default=None),
):
    safe_room = sanitize_room(room_id)
    user_alias = await manager.connect(safe_room, websocket, alias)
    if not user_alias:
        return

    await websocket.send_json({
        "t": "ok",
        "a": user_alias,
        "r": safe_room,
        "u": manager.users(safe_room),
        "h": manager.history(safe_room),
    })

    await manager.broadcast(safe_room, {
        "t": "sys",
        "m": f"{user_alias} joined",
        "u": manager.users(safe_room),
    })

    try:
        while True:
            raw = await websocket.receive_text()
            try:
                pkt = json.loads(raw)
            except json.JSONDecodeError:
                pkt = {"t": "msg", "m": raw}

            if not isinstance(pkt, dict):
                continue

            kind = pkt.get("t")

            if kind == "typing":
                await manager.broadcast(safe_room, {"t": "typ", "a": user_alias}, exclude=websocket)
                continue

            if kind == "rename":
                new_raw = str(pkt.get("a", "")).strip()
                if not new_raw:
                    await websocket.send_json({"t": "sys", "m": "Username cannot be empty."})
                    continue
                if manager.is_rate_limited(websocket):
                    await websocket.send_json({"t": "sys", "m": "Slow down (rate limit)."})
                    continue
                old_alias, new_alias = manager.rename_user(safe_room, websocket, new_raw)
                if old_alias and new_alias and old_alias != new_alias:
                    user_alias = new_alias
                    await websocket.send_json({
                        "t": "ren",
                        "a": new_alias,
                        "u": manager.users(safe_room),
                    })
                    await manager.broadcast(safe_room, {
                        "t": "sys",
                        "m": f"{old_alias} → {new_alias}",
                        "u": manager.users(safe_room),
                    })
                continue

            if kind == "rx":
                msg_id = str(pkt.get("id", ""))
                emoji = str(pkt.get("x", ""))
                updated = manager.toggle_reaction(safe_room, msg_id, user_alias, emoji)
                if updated is not None:
                    await manager.broadcast(safe_room, {"t": "rx", "id": msg_id, "rx": updated})
                continue

            if kind == "stk":
                code = str(pkt.get("s", ""))
                if code not in VALID_STICKERS:
                    continue
                if manager.is_rate_limited(websocket):
                    await websocket.send_json({"t": "sys", "m": "Slow down (rate limit)."})
                    continue
                msg = {
                    "t": "stk",
                    "id": uuid.uuid4().hex[:8],
                    "a": user_alias,
                    "s": code,
                    "ts": int(time.time()),
                }
                if isinstance(pkt.get("rep"), dict):
                    msg["rep"] = {
                        "a": str(pkt["rep"].get("a", ""))[:20],
                        "m": str(pkt["rep"].get("m", ""))[:70],
                    }
                manager.add_msg(safe_room, msg)
                await manager.broadcast(safe_room, msg)
                continue

            # Default: text chat message
            text = str(pkt.get("m", "")).strip()
            if not text:
                continue
            if len(text) > MAX_MESSAGE_LENGTH:
                await websocket.send_json({"t": "sys", "m": f"Max {MAX_MESSAGE_LENGTH} chars."})
                continue
            if manager.is_rate_limited(websocket):
                await websocket.send_json({"t": "sys", "m": "Slow down (rate limit)."})
                continue

            msg = {
                "t": "msg",
                "id": uuid.uuid4().hex[:8],
                "a": user_alias,
                "m": text,
                "ts": int(time.time()),
            }
            if isinstance(pkt.get("rep"), dict):
                msg["rep"] = {
                    "a": str(pkt["rep"].get("a", ""))[:20],
                    "m": str(pkt["rep"].get("m", ""))[:70],
                }
            manager.add_msg(safe_room, msg)
            await manager.broadcast(safe_room, msg)

    except WebSocketDisconnect:
        left = manager.disconnect(safe_room, websocket)
        if left:
            await manager.broadcast(safe_room, {
                "t": "sys",
                "m": f"{left} left",
                "u": manager.users(safe_room),
            })
