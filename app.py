"""
Nutcracker: Snow Mayhem — multiplayer backend (Flask + Flask-SocketIO).

Single-player never needs this server. The server is only used for the
two-player "Snow Mayhem with Friends" mode:

* private rooms with 4-character codes, max 2 players, ready status, host-selected match type
* server-authoritative match state: timer, scores, CO-OP mice AI + Christmas tree HP + waves,
  VERSUS walnut spawns / pickups / ring-outs
* clients send inputs/positions (15 Hz) and gameplay actions; the server validates them
  (types, ranges, speed, distance, room membership), rate-limits them and relays/broadcasts
* periodic snapshots (10 Hz) instead of per-frame broadcasting
* disconnect handling + reconnection grace period (token based) + room cleanup

Run:   python server/app.py            (listens on 0.0.0.0:5000, serves ../index.html at /)
Env:   PORT, HOST, CORS_ORIGINS (comma list or *), NO_BG_THREADS=1 (tick lazily from events)
"""
import math
import os
import random
import re
import secrets
import threading
import time

from flask import Flask, jsonify, send_from_directory
from flask_socketio import SocketIO, emit, join_room, leave_room
from flask import request

VERSION = "1.0.0"
ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))

ARENA_R = 22.0
TICK = 1.0 / 20.0          # simulation rate
SNAP_EVERY = 2             # snapshot every N ticks -> 10 Hz
RECONNECT_GRACE = 30.0     # seconds a disconnected player keeps the slot
ROOM_IDLE_TTL = 15 * 60.0  # empty/idle rooms are deleted
COOP_DURATION = 300.0
VERSUS_DURATION = 120.0
MAX_SPEED = 26.0           # generous: sprint on ice + knockback
CODE_ALPHABET = "ABCDEFGHJKLMNPQRSTUVWXYZ23456789"
CODE_RE = re.compile(r"^[A-Z0-9]{4}$")
COOP_WAVES = [(6, 0), (8, 1), (10, 2)]  # (soldiers, brutes)
TREE_MAX = 300.0

app = Flask(__name__, static_folder=None)
app.config["SECRET_KEY"] = os.environ.get("SECRET_KEY") or secrets.token_hex(16)
_cors = os.environ.get("CORS_ORIGINS", "*").strip()
socketio = SocketIO(
    app,
    cors_allowed_origins="*" if _cors == "*" else [o.strip() for o in _cors.split(",") if o.strip()],
    async_mode=os.environ.get("ASYNC_MODE") or None,  # auto: eventlet/gevent if installed, else threading
    ping_interval=10,
    ping_timeout=20,
    max_http_buffer_size=64 * 1024,
)

LOCK = threading.RLock()
players = {}   # pid -> Player
sid2pid = {}   # socket sid -> pid
rooms = {}     # code -> Room
_last_tick = [time.time()]
_tick_n = [0]


# --------------------------------------------------------------------------- helpers
def num(v, lo, hi):
    """Return a finite float clamped to [lo, hi] or None if invalid."""
    try:
        f = float(v)
    except (TypeError, ValueError):
        return None
    if not math.isfinite(f):
        return None
    return max(lo, min(hi, f))


def clean_name(n):
    n = re.sub(r"[<>&\"'\\]", "", str(n or ""))[:14].strip()
    return n or "Nutcracker"


class Bucket:
    """Token bucket rate limiter."""

    def __init__(self, rate, burst):
        self.rate, self.burst, self.tokens, self.t = rate, burst, burst, time.time()

    def take(self):
        now = time.time()
        self.tokens = min(self.burst, self.tokens + (now - self.t) * self.rate)
        self.t = now
        if self.tokens >= 1:
            self.tokens -= 1
            return True
        return False


class Player:
    def __init__(self, sid, name):
        self.pid = secrets.token_hex(6)
        self.token = secrets.token_urlsafe(18)
        self.sid = sid
        self.name = clean_name(name)
        self.room = None
        self.connected = True
        self.last_seen = time.time()
        self.ready = False
        self.slot = 0
        self.st = {"x": 0.0, "z": 0.0, "y": 0.0, "f": 0.0, "r": 0.0, "d": 0, "hp": 100}
        self.st_t = 0.0
        self.violations = 0
        self.buckets = {"state": Bucket(30, 45), "act": Bucket(14, 24), "hit": Bucket(25, 40), "lobby": Bucket(4, 10)}

    def allow(self, kind):
        ok = self.buckets[kind].take()
        if not ok:
            self.violations += 1
        return ok


class Room:
    def __init__(self, code, mode, host):
        self.code = code
        self.mode = mode
        self.host = host
        self.pids = []
        self.state = "lobby"
        self.countdown_at = 0.0
        self.countdown_n = 0
        self.last_active = time.time()
        self.match = None

    def view(self):
        return {
            "code": self.code,
            "mode": self.mode,
            "host": self.host,
            "state": self.state,
            "players": [
                {"pid": p.pid, "name": p.name, "ready": p.ready, "connected": p.connected, "slot": p.slot}
                for p in (players.get(x) for x in self.pids) if p
            ],
        }


def new_code():
    for _ in range(1000):
        c = "".join(random.choice(CODE_ALPHABET) for _ in range(4))
        if c not in rooms:
            return c
    raise RuntimeError("no free room codes")


def broadcast_room(room):
    socketio.emit("room", room.view(), to=room.code)


def me():
    return players.get(sid2pid.get(request.sid))


def other_of(room, pid):
    for x in room.pids:
        if x != pid:
            return players.get(x)
    return None


# --------------------------------------------------------------------------- HTTP
@app.route("/")
def index():
    return send_from_directory(ROOT, "index.html")


@app.route("/health")
def health():
    return jsonify(ok=True, version=VERSION, rooms=len(rooms), players=len(players))


# --------------------------------------------------------------------------- lobby events
@socketio.on("connect")
def on_connect(auth=None, *_):
    pass


@socketio.on("hello")
def on_hello(data=None, *_):
    data = data if isinstance(data, dict) else {}
    with LOCK:
        tok = data.get("token")
        p = None
        if isinstance(tok, str):
            p = next((q for q in players.values() if q.token == tok), None)
        if p:  # reconnection
            if p.sid in sid2pid and p.sid != request.sid:
                sid2pid.pop(p.sid, None)
            p.sid = request.sid
            p.connected = True
            p.last_seen = time.time()
            p.name = clean_name(data.get("name") or p.name)
        else:
            p = Player(request.sid, data.get("name"))
            players[p.pid] = p
        sid2pid[request.sid] = p.pid
        room_view = None
        room = rooms.get(p.room) if p.room else None
        if room:
            join_room(room.code)
            room_view = room.view()
            o = other_of(room, p.pid)
            if o and o.connected:
                socketio.emit("peer", {"pid": p.pid, "connected": True}, to=o.sid)
            broadcast_room(room)
        return {"ok": True, "pid": p.pid, "token": p.token, "room": room_view,
                "inMatch": bool(room and room.state == "playing"), "version": VERSION}


@socketio.on("create_room")
def on_create(data=None, *_):
    data = data if isinstance(data, dict) else {}
    with LOCK:
        p = me()
        if not p:
            return {"ok": False, "error": "generic"}
        if not p.allow("lobby"):
            return {"ok": False, "error": "rate"}
        _leave(p, reason="left")
        mode = data.get("mode") if data.get("mode") in ("coop", "versus") else "coop"
        room = Room(new_code(), mode, p.pid)
        rooms[room.code] = room
        room.pids.append(p.pid)
        p.room, p.ready, p.slot = room.code, False, 0
        join_room(room.code)
        broadcast_room(room)
        return {"ok": True, "room": room.view()}


@socketio.on("join_room")
def on_join(data=None, *_):
    data = data if isinstance(data, dict) else {}
    with LOCK:
        p = me()
        if not p:
            return {"ok": False, "error": "generic"}
        if not p.allow("lobby"):
            return {"ok": False, "error": "rate"}
        code = str(data.get("code", "")).strip().upper()
        if not CODE_RE.match(code):
            return {"ok": False, "error": "bad_code"}
        room = rooms.get(code)
        if not room:
            return {"ok": False, "error": "not_found"}
        if p.pid in room.pids:
            join_room(code)
            return {"ok": True, "room": room.view()}
        if len(room.pids) >= 2 or room.state != "lobby":
            return {"ok": False, "error": "full"}
        _leave(p, reason="left")
        used = {players[x].slot for x in room.pids if x in players}
        p.slot = 0 if 0 not in used else 1
        room.pids.append(p.pid)
        p.room, p.ready = code, False
        room.last_active = time.time()
        join_room(code)
        broadcast_room(room)
        return {"ok": True, "room": room.view()}


@socketio.on("leave_room")
def on_leave(data=None, *_):
    with LOCK:
        p = me()
        if p:
            _leave(p, reason="peer_left")


def _leave(p, reason="peer_left"):
    room = rooms.get(p.room) if p.room else None
    p.room, p.ready = None, False
    if not room:
        return
    if p.pid in room.pids:
        room.pids.remove(p.pid)
    try:
        leave_room(room.code, sid=p.sid)
    except Exception:
        pass
    if room.state in ("playing", "countdown"):
        o = other_of(room, p.pid)
        if room.state == "playing":
            end_match(room, reason=reason, forced_winner=o.pid if o else None)
        else:
            room.state = "lobby"
        if o:
            socketio.emit("peer", {"pid": p.pid, "left": True}, to=o.sid)
    if not room.pids:
        rooms.pop(room.code, None)
        return
    if room.host == p.pid:
        room.host = room.pids[0]
    for x in room.pids:
        if x in players:
            players[x].ready = False
    broadcast_room(room)


@socketio.on("set_mode")
def on_set_mode(data=None, *_):
    data = data if isinstance(data, dict) else {}
    with LOCK:
        p = me()
        room = rooms.get(p.room) if p and p.room else None
        if not room or room.host != p.pid or room.state != "lobby" or not p.allow("lobby"):
            return
        if data.get("mode") in ("coop", "versus"):
            room.mode = data["mode"]
            for x in room.pids:
                if x in players:
                    players[x].ready = False
            broadcast_room(room)


@socketio.on("ready")
def on_ready(data=None, *_):
    data = data if isinstance(data, dict) else {}
    with LOCK:
        p = me()
        room = rooms.get(p.room) if p and p.room else None
        if not room or room.state != "lobby" or not p.allow("lobby"):
            return
        p.ready = bool(data.get("ready"))
        room.last_active = time.time()
        ps = [players[x] for x in room.pids if x in players]
        if len(ps) == 2 and all(q.ready and q.connected for q in ps):
            room.state = "countdown"
            room.countdown_at = time.time()
            room.countdown_n = 4
        broadcast_room(room)


# --------------------------------------------------------------------------- match
def start_match(room):
    ps = [players[x] for x in room.pids if x in players]
    room.state = "playing"
    dur = COOP_DURATION if room.mode == "coop" else VERSUS_DURATION
    m = {"t0": time.time(), "dur": dur, "time": dur, "scores": {q.pid: 0 for q in ps}, "mice": {}, "next_id": 1,
         "walls": [], "tree": TREE_MAX, "wave": 1, "queue": [], "spawn_t": 0.0, "wave_delay": 0.0,
         "walnuts": {}, "nut_t": 0.0, "hitcd": {}, "kills": {q.pid: 0 for q in ps}}
    room.match = m
    for q in ps:
        sx = (4 if q.slot else -4) if room.mode == "coop" else (9 if q.slot else -9)
        sz = 5 if room.mode == "coop" else 0
        q.st = {"x": float(sx), "z": float(sz), "y": 0.0, "f": 0.0, "r": 0.0, "d": 0, "hp": 100}
        q.st_t = time.time()
    if room.mode == "coop":
        queue_wave(m, 1)
    else:
        for _ in range(6):
            spawn_walnut(m, emit_to=None)
    socketio.emit("start", {"mode": room.mode, "arenaR": ARENA_R, "duration": dur,
                            "players": [{"pid": q.pid, "name": q.name, "slot": q.slot} for q in ps],
                            "walnuts": [dict(id=k, **v) for k, v in m["walnuts"].items()]}, to=room.code)


def end_match(room, reason="time", forced_winner=None, result=None):
    m = room.match
    if not m or room.state != "playing":
        return
    scores = m["scores"]
    winner = None
    if room.mode == "versus":
        if forced_winner:
            winner = forced_winner
        else:
            items = sorted(scores.items(), key=lambda kv: -kv[1])
            if len(items) == 2 and items[0][1] != items[1][1]:
                winner = items[0][0]
    socketio.emit("match_end", {"mode": room.mode, "result": result or ("lose" if room.mode == "coop" else None),
                                "winner": winner, "scores": scores, "tree": round(m["tree"] / TREE_MAX * 100, 1), "wave": m["wave"],
                                "reason": reason}, to=room.code)
    room.state = "lobby"
    room.match = None
    for x in room.pids:
        if x in players:
            players[x].ready = False
    broadcast_room(room)


def queue_wave(m, n):
    s, b = COOP_WAVES[n - 1]
    q = ["s"] * s + ["b"] * b
    random.shuffle(q)
    m["queue"] = q
    m["wave"] = n
    m["spawn_t"] = 0.5


def spawn_mouse(m, kind):
    a = random.random() * math.tau
    mid = m["next_id"]
    m["next_id"] += 1
    r = ARENA_R - 1.0
    m["mice"][mid] = {"id": mid, "k": kind, "x": math.cos(a) * r, "z": math.sin(a) * r, "kx": 0.0, "kz": 0.0,
                      "hp": 6 if kind == "b" else 2, "cd": 0.0, "r": 0.75 if kind == "b" else 0.45}


def spawn_walnut(m, emit_to):
    if len(m["walnuts"]) >= 7:
        return
    for _ in range(20):
        a, d = random.random() * math.tau, 3 + random.random() * (ARENA_R - 5)
        x, z = math.cos(a) * d, math.sin(a) * d
        if all(math.hypot(x - w["x"], z - w["z"]) > 3 for w in m["walnuts"].values()):
            break
    wid = m["next_id"]
    m["next_id"] += 1
    w = {"x": round(x, 2), "z": round(z, 2), "g": 1 if random.random() < 0.12 else 0}
    m["walnuts"][wid] = w
    if emit_to:
        socketio.emit("walnuts", {"list": [dict(id=wid, **w)]}, to=emit_to)


def obb_push(mx, mz, r, w):
    """Push circle (mx,mz,r) out of a snow wall oriented box. Returns new (x,z)."""
    c, s = math.cos(w["rot"]), math.sin(w["rot"])
    wx, wz = mx - w["x"], mz - w["z"]
    lx, lz = wx * c - wz * s, wx * s + wz * c
    hw, hd = 1.6, 0.45
    qx, qz = max(-hw, min(hw, lx)), max(-hd, min(hd, lz))
    dx, dz = lx - qx, lz - qz
    d2 = dx * dx + dz * dz
    if d2 >= r * r:
        return mx, mz
    if d2 > 1e-8:
        d = math.sqrt(d2)
        nlx, nlz, pen = dx / d, dz / d, r - d
    else:
        ex, ez = hw - abs(lx), hd - abs(lz)
        if ex < ez:
            nlx, nlz, pen = (1 if lx >= 0 else -1), 0, ex + r
        else:
            nlx, nlz, pen = 0, (1 if lz >= 0 else -1), ez + r
    nx, nz = nlx * c + nlz * s, -nlx * s + nlz * c
    return mx + nx * pen, mz + nz * pen


def sim_coop(room, dt):
    m = room.match
    now = time.time()
    ps = [players[x] for x in room.pids if x in players]
    alive_ps = [q for q in ps if q.connected and not q.st.get("d")]
    m["walls"] = [w for w in m["walls"] if w["exp"] > now]
    # spawning
    if m["queue"]:
        m["spawn_t"] -= dt
        if m["spawn_t"] <= 0:
            spawn_mouse(m, m["queue"].pop())
            m["spawn_t"] = 0.8
    elif not m["mice"]:
        if m["wave"] >= len(COOP_WAVES):
            end_match(room, reason="cleared", result="win")
            return
        m["wave_delay"] += dt
        if m["wave_delay"] > 4.0:
            m["wave_delay"] = 0.0
            queue_wave(m, m["wave"] + 1)
            socketio.emit("wave", {"n": m["wave"]}, to=room.code)
    mice = list(m["mice"].values())
    for mo in mice:
        mo["cd"] -= dt
        tx, tz, target = 0.0, 0.0, None
        best = 7.0
        for q in alive_ps:
            d = math.hypot(q.st["x"] - mo["x"], q.st["z"] - mo["z"])
            if d < best:
                best, target = d, q
        if target:
            tx, tz = target.st["x"], target.st["z"]
        dx, dz = tx - mo["x"], tz - mo["z"]
        d = math.hypot(dx, dz) or 1.0
        spd = 2.0 if mo["k"] == "b" else 2.7
        stop = 1.0 if target else 2.6
        vx, vz = (dx / d * spd, dz / d * spd) if d > stop else (0.0, 0.0)
        mo["x"] += (vx + mo["kx"]) * dt
        mo["z"] += (vz + mo["kz"]) * dt
        k = math.exp(-4 * dt)
        mo["kx"] *= k
        mo["kz"] *= k
        # attacks
        if mo["cd"] <= 0:
            if target and d < 1.3 + mo["r"]:
                mo["cd"] = 1.2
                socketio.emit("hurt", {"dmg": 18 if mo["k"] == "b" else 10, "x": mo["x"], "z": mo["z"]}, to=target.sid)
            elif not target and math.hypot(mo["x"], mo["z"]) < 3.0:
                mo["cd"] = 1.2
                m["tree"] -= 3 if mo["k"] == "b" else 1.5
    # separation, walls, tree, arena
    for i, a in enumerate(mice):
        for b in mice[i + 1:]:
            dx, dz = a["x"] - b["x"], a["z"] - b["z"]
            d = math.hypot(dx, dz)
            rr = a["r"] + b["r"]
            if 1e-3 < d < rr:
                push = (rr - d) * 0.5
                a["x"] += dx / d * push
                a["z"] += dz / d * push
                b["x"] -= dx / d * push
                b["z"] -= dz / d * push
    for mo in mice:
        for w in m["walls"]:
            mo["x"], mo["z"] = obb_push(mo["x"], mo["z"], mo["r"], w)
        d = math.hypot(mo["x"], mo["z"])
        if d < 2.1 + mo["r"] and d > 1e-3:
            mo["x"] *= (2.1 + mo["r"]) / d
            mo["z"] *= (2.1 + mo["r"]) / d
        lim = ARENA_R - mo["r"]
        if d > lim:
            mo["x"] *= lim / d
            mo["z"] *= lim / d
    if m["tree"] <= 0:
        m["tree"] = 0
        end_match(room, reason="tree", result="lose")


def sim_versus(room, dt):
    m = room.match
    m["nut_t"] += dt
    if m["nut_t"] > 2.0:
        m["nut_t"] = 0.0
        spawn_walnut(m, emit_to=room.code)


def tick_room(room, dt, snap):
    now = time.time()
    if room.state == "countdown":
        elapsed = now - room.countdown_at
        n = 3 - int(elapsed)
        ps = [players[x] for x in room.pids if x in players]
        if len(ps) < 2 or not all(q.connected for q in ps):
            room.state = "lobby"
            broadcast_room(room)
            return
        if n != room.countdown_n and n > 0:
            room.countdown_n = n
            socketio.emit("countdown", {"n": n}, to=room.code)
        if elapsed >= 3.0:
            start_match(room)
        return
    if room.state != "playing" or not room.match:
        return
    m = room.match
    m["time"] = max(0.0, m["dur"] - (now - m["t0"]))
    room.last_active = now
    if room.mode == "coop":
        sim_coop(room, dt)
    else:
        sim_versus(room, dt)
    if room.state != "playing":
        return
    if m["time"] <= 0:
        end_match(room, reason="time", result="lose" if room.mode == "coop" else None)
        return
    if snap:
        ps = [players[x] for x in room.pids if x in players]
        socketio.emit("snap", {
            "time": round(m["time"], 1),
            "players": {q.pid: {"x": q.st["x"], "z": q.st["z"], "y": q.st["y"], "f": q.st["f"], "r": q.st["r"],
                                "d": q.st["d"], "c": q.connected} for q in ps},
            "mice": [[mo["id"], round(mo["x"], 2), round(mo["z"], 2), mo["k"], mo["hp"]] for mo in m["mice"].values()],
            "tree": round(m["tree"] / TREE_MAX * 100, 1), "scores": m["scores"], "wave": m["wave"]}, to=room.code)


def tick_all():
    with LOCK:
        now = time.time()
        dt = now - _last_tick[0]
        if dt < TICK * 0.9:
            return
        dt = min(dt, 0.25)
        _last_tick[0] = now
        _tick_n[0] += 1
        snap = _tick_n[0] % SNAP_EVERY == 0
        for room in list(rooms.values()):
            tick_room(room, dt, snap)
        # cleanup: expired disconnected players & idle rooms
        if _tick_n[0] % 20 == 0:
            for p in list(players.values()):
                if not p.connected and now - p.last_seen > RECONNECT_GRACE:
                    _leave(p, reason="peer_left")
                    players.pop(p.pid, None)
            for code, room in list(rooms.items()):
                if now - room.last_active > ROOM_IDLE_TTL and room.state != "playing":
                    for x in room.pids:
                        if x in players:
                            players[x].room = None
                    rooms.pop(code, None)


def ticker():
    while True:
        tick_all()
        socketio.sleep(TICK)


def maybe_tick():
    """Lazy ticking for hosts that forbid background threads (NO_BG_THREADS=1)."""
    if os.environ.get("NO_BG_THREADS") == "1":
        tick_all()


# --------------------------------------------------------------------------- in-match events
def in_match(p):
    room = rooms.get(p.room) if p and p.room else None
    if room and room.state == "playing" and room.match and p.pid in room.pids:
        return room
    return None


@socketio.on("state")
def on_state(data=None, *_):
    maybe_tick()
    if not isinstance(data, dict):
        return
    with LOCK:
        p = me()
        room = in_match(p)
        if not room or not p.allow("state"):
            return
        x, z = num(data.get("x"), -60, 60), num(data.get("z"), -60, 60)
        if x is None or z is None:
            p.violations += 1
            return
        now = time.time()
        dt = max(0.02, now - p.st_t)
        dist = math.hypot(x - p.st["x"], z - p.st["z"])
        if dist > MAX_SPEED * dt + 3.0 and dist > 0.1:
            # teleport / speed hack: ignore unless it is a respawn near a spawn point
            if math.hypot(x, z) > 10.5:
                p.violations += 1
                return
        p.st.update(x=x, z=z, y=num(data.get("y"), -10, 20) or 0.0, f=num(data.get("f"), -100, 100) or 0.0,
                    r=num(data.get("r"), 0, 2.5) or 0.0, d=1 if data.get("d") else 0, hp=int(num(data.get("hp"), 0, 100) or 0))
        p.st_t = now
        p.last_seen = now


@socketio.on("act")
def on_act(data=None, *_):
    maybe_tick()
    if not isinstance(data, dict):
        return
    with LOCK:
        p = me()
        room = in_match(p)
        if not room or not p.allow("act"):
            return
        typ = data.get("type")
        if typ not in ("ball", "throw", "build", "unbuild", "ball_make"):
            return
        out = {"type": typ}
        for k, lo, hi in (("x", -60, 60), ("z", -60, 60), ("vx", -30, 30), ("vz", -30, 30), ("r", 0.3, 2.5), ("rot", -100, 100)):
            if k in data:
                v = num(data.get(k), lo, hi)
                if v is None:
                    return
                out[k] = v
        if typ in ("ball", "throw", "build", "unbuild") and ("x" not in out or "z" not in out):
            return
        if "x" in out and math.hypot(out["x"] - p.st["x"], out["z"] - p.st["z"]) > 8:
            p.violations += 1
            return
        if typ == "build":
            out["btype"] = "ramp" if data.get("btype") == "ramp" else "wall"
            if out["btype"] == "wall":
                m = room.match
                mine = [w for w in m["walls"] if w["pid"] == p.pid]
                if len(mine) >= 8:
                    m["walls"].remove(mine[0])
                m["walls"].append({"x": out["x"], "z": out["z"], "rot": out.get("rot", 0.0), "pid": p.pid, "exp": time.time() + 45})
        if typ == "unbuild":
            m = room.match
            m["walls"] = [w for w in m["walls"] if not (w["pid"] == p.pid and math.hypot(w["x"] - out["x"], w["z"] - out["z"]) < 0.5)]
        o = other_of(room, p.pid)
        if o and o.connected:
            socketio.emit("peer_event", out, to=o.sid)


@socketio.on("hit_mouse")
def on_hit_mouse(data=None, *_):
    maybe_tick()
    if not isinstance(data, dict):
        return
    with LOCK:
        p = me()
        room = in_match(p)
        if not room or room.mode != "coop" or not p.allow("hit"):
            return
        m = room.match
        try:
            mid = int(data.get("id"))
        except (TypeError, ValueError):
            return
        mo = m["mice"].get(mid)
        if not mo:
            return
        dmg = int(num(data.get("dmg"), 1, 6) or 1)
        if math.hypot(mo["x"] - p.st["x"], mo["z"] - p.st["z"]) > 30:
            p.violations += 1
            return
        kx, kz = num(data.get("kx"), -15, 15) or 0.0, num(data.get("kz"), -15, 15) or 0.0
        mo["hp"] -= dmg
        mo["kx"] += kx
        mo["kz"] += kz
        socketio.emit("mouse_hit", {"id": mid, "by": p.pid}, to=room.code)
        if mo["hp"] <= 0:
            pts = 150 if mo["k"] == "b" else 50
            m["scores"][p.pid] = m["scores"].get(p.pid, 0) + pts
            m["kills"][p.pid] = m["kills"].get(p.pid, 0) + 1
            del m["mice"][mid]
            socketio.emit("mouse_dead", {"id": mid, "by": p.pid, "pts": pts}, to=room.code)


@socketio.on("hit_player")
def on_hit_player(data=None, *_):
    maybe_tick()
    if not isinstance(data, dict):
        return
    with LOCK:
        p = me()
        room = in_match(p)
        if not room or room.mode != "versus" or not p.allow("hit"):
            return
        o = other_of(room, p.pid)
        if not o or not o.connected:
            return
        m = room.match
        now = time.time()
        if now - m["hitcd"].get(o.pid, 0) < 0.25:
            return
        if math.hypot(o.st["x"] - p.st["x"], o.st["z"] - p.st["z"]) > 30:
            p.violations += 1
            return
        kx, kz = num(data.get("kx"), -1, 1), num(data.get("kz"), -1, 1)
        power = num(data.get("power"), 0, 22)
        if kx is None or kz is None or power is None:
            return
        l = math.hypot(kx, kz) or 1.0
        m["hitcd"][o.pid] = now
        pts = 2 if data.get("kind") == "ball" else 1
        m["scores"][p.pid] = m["scores"].get(p.pid, 0) + pts
        socketio.emit("knocked", {"kx": kx / l, "kz": kz / l, "power": power, "by": p.pid}, to=o.sid)


@socketio.on("collect")
def on_collect(data=None, *_):
    maybe_tick()
    if not isinstance(data, dict):
        return
    with LOCK:
        p = me()
        room = in_match(p)
        if not room or room.mode != "versus" or not p.allow("act"):
            return
        m = room.match
        try:
            wid = int(data.get("id"))
        except (TypeError, ValueError):
            return
        w = m["walnuts"].get(wid)
        if not w:
            return
        if math.hypot(w["x"] - p.st["x"], w["z"] - p.st["z"]) > 3.2:
            p.violations += 1
            return
        del m["walnuts"][wid]
        pts = 10 if w["g"] else 3
        m["scores"][p.pid] = m["scores"].get(p.pid, 0) + pts
        socketio.emit("walnut_taken", {"id": wid, "by": p.pid, "pts": pts}, to=room.code)


@socketio.on("ringout")
def on_ringout(data=None, *_):
    maybe_tick()
    with LOCK:
        p = me()
        room = in_match(p)
        if not room or room.mode != "versus" or not p.allow("act"):
            return
        o = other_of(room, p.pid)
        m = room.match
        if o:
            m["scores"][o.pid] = m["scores"].get(o.pid, 0) + 5
        p.st.update(x=9.0 if p.slot else -9.0, z=0.0)
        p.st_t = time.time()


@socketio.on("tick")
def on_tick(data=None, *_):
    """Clients in a room send this every 0.5 s; drives the simulation when NO_BG_THREADS=1."""
    maybe_tick()


@socketio.on("down")
def on_down(data=None, *_):
    maybe_tick()


@socketio.on("disconnect")
def on_disconnect(*args):
    with LOCK:
        pid = sid2pid.pop(request.sid, None)
        p = players.get(pid)
        if not p or p.sid != request.sid:
            return
        p.connected = False
        p.last_seen = time.time()
        room = rooms.get(p.room) if p.room else None
        if room:
            o = other_of(room, p.pid)
            if o and o.connected:
                socketio.emit("peer", {"pid": p.pid, "connected": False}, to=o.sid)
            if room.state == "countdown":
                room.state = "lobby"
            p.ready = False
            broadcast_room(room)


_ticker_started = [False]


def start_ticker():
    if os.environ.get("NO_BG_THREADS") == "1" or _ticker_started[0]:
        return
    _ticker_started[0] = True
    socketio.start_background_task(ticker)


start_ticker()

if __name__ == "__main__":
    host = os.environ.get("HOST", "0.0.0.0")
    port = int(os.environ.get("PORT", "5000"))
    print(f"Nutcracker: Snow Mayhem server v{VERSION} on http://{host}:{port}  (open this URL in the browser)")
    socketio.run(app, host=host, port=port, allow_unsafe_werkzeug=True)
