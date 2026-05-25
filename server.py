"""
Professional Gartic Phone LAN Clone Server

Features:
- LAN / VPN multiplayer
- Realtime websocket drawing sync
- Room system
- Host migration
- Reconnect support
- Stroke batching
- Replay system
- Event-driven architecture
- Tick-based timers
- Server authority
- Anti-spam validation
- Heartbeat system
- Async-safe broadcasting

Run:
    pip install fastapi uvicorn websockets
    python server.py
"""

import asyncio
import json
import secrets
import string
import time
import uuid
from collections import deque
from dataclasses import dataclass, field
from enum import Enum
from typing import Dict, List, Optional, Any

from fastapi import FastAPI, WebSocket, WebSocketDisconnect
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import FileResponse
from fastapi.staticfiles import StaticFiles
import uvicorn

# ============================================================
# CONFIG
# ============================================================

MAX_PLAYERS = 8
ROOM_CODE_LENGTH = 4
MAX_MESSAGE_SIZE = 1024 * 1024
PING_TIMEOUT = 20
RECONNECT_TIMEOUT = 45
ROOM_IDLE_TIMEOUT = 60 * 30
WRITE_TIME = 60
DRAW_TIME = 90
GUESS_TIME = 60
SERVER_TICK_RATE = 1
MAX_STROKES_PER_PACKET = 64
MAX_CHAT_LENGTH = 200
MAX_NAME_LENGTH = 20

# ============================================================
# APP
# ============================================================

app = FastAPI()

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_methods=["*"],
    allow_headers=["*"],
)

app.mount("/static", StaticFiles(directory="static"), name="static")

# ============================================================
# ENUMS
# ============================================================

class Phase(str, Enum):
    LOBBY = "lobby"
    WRITING = "writing"
    DRAWING = "drawing"
    GUESSING = "guessing"
    RESULTS = "results"

# ============================================================
# DATA CLASSES
# ============================================================

@dataclass
class Stroke:
    x: float
    y: float
    color: str
    size: int
    dragging: bool
    timestamp: float

@dataclass
class ReplayEntry:
    entry_type: str
    author: str
    content: Any
    created_at: float

@dataclass
class Player:
    id: str
    name: str
    websocket: Optional[WebSocket] = None
    ready: bool = False
    connected: bool = True
    reconnect_token: str = ""
    disconnected_at: Optional[float] = None
    latency: int = 0
    last_ping: float = field(default_factory=time.time)
    outgoing_queue: asyncio.Queue = field(default_factory=asyncio.Queue)
    writer_task: Optional[asyncio.Task] = None

    def to_dict(self):
        return {
            "id": self.id,
            "name": self.name,
            "ready": self.ready,
            "connected": self.connected,
            "latency": self.latency,
        }

# ============================================================
# ROOM
# ============================================================

class Room:
    def __init__(self, code: str):
        self.code = code
        self.players: Dict[str, Player] = {}
        self.host_id: Optional[str] = None

        self.phase = Phase.LOBBY
        self.phase_id = 0
        self.round_index = 0
        self.max_rounds = 0

        self.phase_started_at = time.time()
        self.phase_end_time = 0

        self.created_at = time.time()
        self.last_activity = time.time()

        self.assignments: Dict[str, str] = {}
        self.submissions: Dict[str, Any] = {}

        self.chains: Dict[str, List[ReplayEntry]] = {}

        self.timer_task: Optional[asyncio.Task] = None
        self.heartbeat_task: Optional[asyncio.Task] = None

        self.lock = asyncio.Lock()

    def active_players(self):
        return [p for p in self.players.values() if p.connected]

    def all_ready(self):
        players = self.active_players()
        return len(players) >= 2 and all(p.ready for p in players)

    def all_submitted(self):
        return len(self.submissions) >= len(self.active_players())

    def player_list(self):
        return [p.to_dict() for p in self.players.values()]

    def next_host(self):
        for pid, player in self.players.items():
            if player.connected:
                self.host_id = pid
                return

# ============================================================
# GLOBALS
# ============================================================

rooms: Dict[str, Room] = {}

# ============================================================
# HELPERS
# ============================================================


def generate_room_code():
    while True:
        code = ''.join(
            secrets.choice(string.ascii_uppercase)
            for _ in range(ROOM_CODE_LENGTH)
        )

        if code not in rooms:
            return code


def now():
    return time.time()


async def queue_message(player: Player, payload: dict):
    if player.connected:
        await player.outgoing_queue.put(payload)


async def writer_loop(player: Player):
    while player.connected and player.websocket:
        try:
            payload = await player.outgoing_queue.get()
            await player.websocket.send_json(payload)
        except:
            player.connected = False
            return


async def send(player: Player, payload: dict):
    await queue_message(player, payload)


async def broadcast(room: Room, payload: dict, exclude: Optional[str] = None):
    for pid, player in room.players.items():
        if pid == exclude:
            continue

        if player.connected:
            await queue_message(player, payload)

# ============================================================
# TIMER SYSTEM
# ============================================================

async def timer_loop(room: Room):
    while True:
        try:
            remaining = int(room.phase_end_time - now())

            if remaining <= 0:
                await advance_phase(room)
                return

            await broadcast(room, {
                "type": "timer_sync",
                "remaining": remaining,
                "phase": room.phase,
                "phase_id": room.phase_id,
            })

            await asyncio.sleep(SERVER_TICK_RATE)

        except asyncio.CancelledError:
            return


async def start_phase_timer(room: Room, duration: int):
    if room.timer_task:
        room.timer_task.cancel()

    room.phase_started_at = now()
    room.phase_end_time = now() + duration

    room.timer_task = asyncio.create_task(timer_loop(room))

# ============================================================
# GAME FLOW
# ============================================================

async def begin_game(room: Room):
    async with room.lock:
        room.phase = Phase.WRITING
        room.phase_id += 1
        room.round_index = 0

        active = room.active_players()

        room.max_rounds = len(active)

        room.chains = {
            player.id: []
            for player in active
        }

        room.assignments = {
            player.id: player.id
            for player in active
        }

        room.submissions = {}

        await broadcast(room, {
            "type": "game_started",
            "phase": room.phase,
            "phase_id": room.phase_id,
            "round": room.round_index,
        })

        for player in active:
            await send(player, {
                "type": "your_task",
                "phase": room.phase,
                "phase_id": room.phase_id,
                "prompt": None,
                "chain_owner": player.id,
            })

        await start_phase_timer(room, WRITE_TIME)


async def advance_phase(room: Room):
    async with room.lock:

        apply_submissions(room)

        room.submissions = {}
        room.round_index += 1
        room.phase_id += 1

        if room.round_index >= room.max_rounds:
            await show_results(room)
            return

        if room.phase == Phase.WRITING:
            room.phase = Phase.DRAWING
            duration = DRAW_TIME

        elif room.phase == Phase.DRAWING:
            room.phase = Phase.GUESSING
            duration = GUESS_TIME

        else:
            room.phase = Phase.DRAWING
            duration = DRAW_TIME

        generate_assignments(room)

        await broadcast(room, {
            "type": "phase_changed",
            "phase": room.phase,
            "phase_id": room.phase_id,
            "round": room.round_index,
        })

        for player_id, chain_owner in room.assignments.items():
            player = room.players[player_id]

            chain = room.chains[chain_owner]
            latest = chain[-1] if chain else None

            await send(player, {
                "type": "your_task",
                "phase": room.phase,
                "phase_id": room.phase_id,
                "chain_owner": chain_owner,
                "prompt": serialize_entry(latest) if latest else None,
            })

        await start_phase_timer(room, duration)


async def show_results(room: Room):
    room.phase = Phase.RESULTS

    if room.timer_task:
        room.timer_task.cancel()

    payload = {
        "type": "results",
        "chains": {
            key: [serialize_entry(entry) for entry in value]
            for key, value in room.chains.items()
        }
    }

    await broadcast(room, payload)

    for player in room.players.values():
        player.ready = False

    room.phase = Phase.LOBBY

# ============================================================
# GAME HELPERS
# ============================================================


def generate_assignments(room: Room):
    ids = list(room.players.keys())
    total = len(ids)

    assignments = {}

    for index, player_id in enumerate(ids):
        chain_index = (index + room.round_index) % total
        assignments[player_id] = ids[chain_index]

    room.assignments = assignments



def apply_submissions(room: Room):
    for player_id, content in room.submissions.items():

        if player_id not in room.assignments:
            continue

        chain_owner = room.assignments[player_id]

        if chain_owner not in room.chains:
            continue

        player = room.players[player_id]

        if room.phase in [Phase.WRITING, Phase.GUESSING]:
            entry = ReplayEntry(
                entry_type="text",
                author=player.name,
                content=content,
                created_at=now(),
            )

        else:
            entry = ReplayEntry(
                entry_type="drawing",
                author=player.name,
                content=content,
                created_at=now(),
            )

        room.chains[chain_owner].append(entry)



def serialize_entry(entry: ReplayEntry):
    return {
        "type": entry.entry_type,
        "author": entry.author,
        "content": entry.content,
        "created_at": entry.created_at,
    }

# ============================================================
# DRAWING EVENTS
# ============================================================

async def handle_stroke(room: Room, player: Player, data: dict):

    if room.phase != Phase.DRAWING:
        return

    strokes = data.get("strokes", [])

    if len(strokes) > MAX_STROKES_PER_PACKET:
        return

    payload = {
        "type": "stroke_batch",
        "player_id": player.id,
        "phase_id": room.phase_id,
        "strokes": strokes,
        "timestamp": now(),
    }

    await broadcast(room, payload, exclude=player.id)

# ============================================================
# HEARTBEAT
# ============================================================

async def heartbeat_loop(room: Room):
    while True:
        try:
            current = now()

            disconnected = []

            for player in room.players.values():
                if current - player.last_ping > PING_TIMEOUT:
                    player.connected = False
                    player.disconnected_at = current
                    disconnected.append(player.id)

            for pid in disconnected:
                await broadcast(room, {
                    "type": "player_disconnected",
                    "player_id": pid,
                })

            await cleanup_disconnected(room)

            await asyncio.sleep(5)

        except asyncio.CancelledError:
            return

# ============================================================
# CLEANUP
# ============================================================

async def cleanup_disconnected(room: Room):
    current = now()

    remove = []

    for pid, player in room.players.items():

        if not player.connected and player.disconnected_at:

            if current - player.disconnected_at > RECONNECT_TIMEOUT:
                remove.append(pid)

    for pid in remove:
        del room.players[pid]

        await broadcast(room, {
            "type": "player_removed",
            "player_id": pid,
        })

    if room.host_id not in room.players:
        room.next_host()

# ============================================================
# WEBSOCKET
# ============================================================

@app.websocket("/ws/{room_code}/{player_id}")
async def websocket_endpoint(
    websocket: WebSocket,
    room_code: str,
    player_id: str,
):

    await websocket.accept()

    if room_code not in rooms:
        await websocket.close()
        return

    room = rooms[room_code]

    if player_id not in room.players:
        await websocket.close()
        return

    player = room.players[player_id]

    player.websocket = websocket
    player.connected = True
    player.last_ping = now()

    if player.writer_task:
        player.writer_task.cancel()

    player.writer_task = asyncio.create_task(writer_loop(player))

    await broadcast(room, {
        "type": "player_connected",
        "player_id": player.id,
    })

    await send(player, {
        "type": "room_state",
        "phase": room.phase,
        "phase_id": room.phase_id,
        "players": room.player_list(),
        "host_id": room.host_id,
    })

    try:
        while True:

            raw = await websocket.receive_text()

            if len(raw) > MAX_MESSAGE_SIZE:
                continue

            data = json.loads(raw)

            msg_type = data.get("type")

            player.last_ping = now()

            # ============================================
            # HEARTBEAT
            # ============================================

            if msg_type == "ping":
                await send(player, {
                    "type": "pong",
                    "server_time": now(),
                })

            # ============================================
            # READY
            # ============================================

            elif msg_type == "ready":

                player.ready = bool(data.get("ready"))

                await broadcast(room, {
                    "type": "player_ready",
                    "players": room.player_list(),
                })

                if room.all_ready() and player.id == room.host_id:
                    await begin_game(room)

            # ============================================
            # CHAT
            # ============================================

            elif msg_type == "chat":

                text = str(data.get("text", ""))[:MAX_CHAT_LENGTH]

                await broadcast(room, {
                    "type": "chat",
                    "author": player.name,
                    "text": text,
                })

            # ============================================
            # STROKES
            # ============================================

            elif msg_type == "stroke_batch":
                await handle_stroke(room, player, data)

            # ============================================
            # SUBMIT
            # ============================================

            elif msg_type == "submit":

                phase_id = data.get("phase_id")

                if phase_id != room.phase_id:
                    continue

                room.submissions[player.id] = data.get("content")

                await broadcast(room, {
                    "type": "submission_progress",
                    "submitted": len(room.submissions),
                    "total": len(room.active_players()),
                })

                if room.all_submitted():
                    await advance_phase(room)

    except WebSocketDisconnect:
        player.connected = False
        player.disconnected_at = now()

        await broadcast(room, {
            "type": "player_disconnected",
            "player_id": player.id,
        })

# ============================================================
# HTTP
# ============================================================

@app.get("/")
async def index():
    return FileResponse("static/index.html")


@app.post("/create_room")
async def create_room():

    code = generate_room_code()

    room = Room(code)

    rooms[code] = room

    room.heartbeat_task = asyncio.create_task(
        heartbeat_loop(room)
    )

    return {
        "code": code,
    }


@app.post("/join_room")
async def join_room(data: dict):

    code = data.get("code", "").upper()
    name = data.get("name", "").strip()[:MAX_NAME_LENGTH]

    if code not in rooms:
        return {"error": "Room not found"}

    room = rooms[code]

    if len(room.players) >= MAX_PLAYERS:
        return {"error": "Room full"}

    player_id = str(uuid.uuid4())[:8]

    player = Player(
        id=player_id,
        name=name,
        reconnect_token=secrets.token_hex(16),
    )

    room.players[player_id] = player

    if not room.host_id:
        room.host_id = player_id

    await broadcast(room, {
        "type": "player_joined",
        "players": room.player_list(),
    })

    return {
        "player_id": player_id,
        "room_code": code,
        "host_id": room.host_id,
        "reconnect_token": player.reconnect_token,
    }

# ============================================================
# MAIN
# ============================================================

if __name__ == "__main__":

    import socket

    hostname = socket.gethostname()

    try:
        local_ip = socket.gethostbyname(hostname)
    except:
        local_ip = "127.0.0.1"

    print()
    print("=" * 60)
    print("GARTIC LAN PROFESSIONAL SERVER")
    print("=" * 60)
    print(f"Local: http://localhost:8000")
    print(f"LAN:   http://{local_ip}:8000")
    print("=" * 60)
    print()

    uvicorn.run(
        "server:app",
        host="0.0.0.0",
        port=8000,
        reload=False,
    )

