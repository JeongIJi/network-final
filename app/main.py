import asyncio
import json
import os
import secrets
import threading
import time
from contextlib import asynccontextmanager

import jwt
import paho.mqtt.client as mqtt
from fastapi import Depends, FastAPI, HTTPException, Query
from fastapi.responses import StreamingResponse
from fastapi.security import HTTPAuthorizationCredentials, HTTPBearer
from pydantic import BaseModel

from alerts import AlertEngine
from events import Broadcaster
from store import Store
from validate import parse_and_validate

# ── 설정 ─────────────────────────────────────────
JWT_SECRET = os.environ.get("JWT_SECRET") or secrets.token_hex(32)
JWT_ALG = "HS256"
TOKEN_TTL = 3600  # 토큰 유효 시간(초)

USERS = {
    "viewer": (os.environ.get("VIEWER_PW", ""), "viewer"),
    "manager": (os.environ.get("MANAGER_PW", ""), "manager"),
}

MQTT_HOST = os.environ.get("MQTT_HOST", "mosquitto")
MQTT_PORT = int(os.environ.get("MQTT_PORT", "1883"))
MQTT_USER = os.environ.get("MQTT_USER", "")
MQTT_PW = os.environ.get("MQTT_PW", "")
PREFIX = os.environ.get("MQTT_PREFIX", "").strip("/")

SSE_PING_SEC = 15  # 이 시간 동안 보낼 것이 없으면 연결 유지용 주석을 보낸다


def now_ms() -> int:
    """서버 기준 현재 시각(밀리초)."""
    return int(time.time() * 1000)


store = Store()
broadcaster = Broadcaster()
alert_engine = AlertEngine(store)
alert_engine.listeners.append(lambda a: broadcaster.publish("alert", a))

# ── 기기 목록 (메모리) ─────────────────────────────
devices: dict[str, dict] = {}
devices_lock = threading.Lock()
stats = {"received": 0, "valid": 0, "invalid": 0}


def register_device(room: str, dtype: str, device_id: str) -> dict:
    d = devices.get(device_id)
    if d is None:
        d = {"device_id": device_id, "type": dtype, "room": room,
             "last_status": None, "last_seen": None,
             "last_seq": None, "reported_status": None}
        devices[device_id] = d
    else:
        d["room"] = room
    return d


# ── MQTT 콜백 (paho 스레드에서 실행됨) ──────────────
def on_connect(client, userdata, flags, reason_code, properties):
    if reason_code.is_failure:
        print(f"[mqtt] 접속 실패: {reason_code}", flush=True)
        return
    client.subscribe(f"{PREFIX}/#", qos=1)
    print(f"[mqtt] 접속 성공, 구독: {PREFIX}/#", flush=True)


def on_message(client, userdata, msg):
    try:
        handle_message(msg.topic, msg.payload)
    except Exception as e:
        print(f"[mqtt] 처리 오류 {msg.topic}: {e!r}", flush=True)


def handle_message(topic: str, payload: bytes):
    if not topic.startswith(PREFIX + "/"):
        return
    parts = topic[len(PREFIX) + 1:].split("/")  # [방, 종류, 기기ID, (꼬리)]
    if len(parts) < 3:
        return
    room, dtype, device_id = parts[0], parts[1], parts[2]
    tail = parts[3] if len(parts) >= 4 else None
    t = now_ms()

    if tail is None:
        # 측정값: 검증을 통과한 것만 저장 · 경보 판정 · SSE
        m = parse_and_validate(dtype, payload)
        with devices_lock:
            stats["received"] += 1
            d = register_device(room, dtype, device_id)
            if m is None:
                stats["invalid"] += 1
                return
            stats["valid"] += 1
            d["last_seen"] = t
            is_dup = d["last_seq"] == m["seq"]  # 바로 앞과 같은 seq 면 중복
            d["last_seq"] = m["seq"]
        store.add_reading(device_id, m["seq"], m["ts"], t, m["data"])
        alert_engine.on_reading(device_id, dtype, room, m["data"], t)
        if dtype != "imu" and not is_dup:  # imu 는 너무 많아서 SSE 에서 생략
            broadcaster.publish("reading", {"device_id": device_id, "seq": m["seq"],
                                            "ts": m["ts"], "data": m["data"]})
    elif tail == "status":
        with devices_lock:
            d = register_device(room, dtype, device_id)
            d["last_status"] = payload.decode("utf-8", "replace").strip()
    # cmd · ack 는 나중 단계에서 처리


# ── 기기 상태 판정 (계약서 3절) ─────────────────────
STALE_MS = {"vent": 90_000, "door": None}
STALE_DEFAULT_MS = 30_000


def device_status(d: dict) -> str:
    """offline → stale → online 순서로 판정."""
    if d["last_status"] == "offline":
        return "offline"
    limit = STALE_MS.get(d["type"], STALE_DEFAULT_MS)
    if limit is not None and d["last_seen"] is not None:
        if now_ms() - d["last_seen"] > limit:
            return "stale"
    return "online"


# ── 1초 타이머: 문 열림 120초 검사 · 상태 변화 SSE ─────────
stop_event = threading.Event()


def check_status_changes():
    changed = []
    with devices_lock:
        for d in devices.values():
            st = device_status(d)
            if st != d["reported_status"]:
                d["reported_status"] = st
                changed.append({"device_id": d["device_id"], "status": st})
    for c in changed:
        broadcaster.publish("status", c)


def ticker():
    while not stop_event.wait(1.0):
        try:
            alert_engine.tick()
            check_status_changes()
        except Exception as e:
            print(f"[tick] 오류: {e!r}", flush=True)


# ── 시작·종료 ────────────────────────────────────
mqtt_client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2,
                          client_id=f"bridge-{secrets.token_hex(4)}")


@asynccontextmanager
async def lifespan(app: FastAPI):
    broadcaster.bind(asyncio.get_running_loop())
    mqtt_client.username_pw_set(MQTT_USER, MQTT_PW)
    mqtt_client.on_connect = on_connect
    mqtt_client.on_message = on_message
    mqtt_client.reconnect_delay_set(min_delay=1, max_delay=5)
    mqtt_client.connect_async(MQTT_HOST, MQTT_PORT, keepalive=30)
    mqtt_client.loop_start()
    threading.Thread(target=ticker, daemon=True).start()
    yield
    stop_event.set()
    mqtt_client.loop_stop()
    mqtt_client.disconnect()


app = FastAPI(lifespan=lifespan)


# ── 인증 ─────────────────────────────────────────
class LoginRequest(BaseModel):
    username: str
    password: str


bearer = HTTPBearer(auto_error=False)


def decode_token(token: str) -> dict:
    try:
        payload = jwt.decode(token, JWT_SECRET, algorithms=[JWT_ALG])
    except jwt.PyJWTError:
        raise HTTPException(status_code=401, detail="invalid token")
    if payload.get("role") not in ("viewer", "manager"):
        raise HTTPException(status_code=401, detail="invalid token")
    return payload


def current_user(cred: HTTPAuthorizationCredentials | None = Depends(bearer)) -> dict:
    if cred is None:
        raise HTTPException(status_code=401, detail="missing token")
    return decode_token(cred.credentials)


def manager_only(user: dict = Depends(current_user)) -> dict:
    if user["role"] != "manager":
        raise HTTPException(status_code=403, detail="manager only")
    return user


# ── API ──────────────────────────────────────────
@app.get("/api/v1/health")
def health():
    return {"status": "ok"}


@app.post("/api/v1/auth/login")
def login(req: LoginRequest):
    user = USERS.get(req.username)
    if user is None or not user[0] or not secrets.compare_digest(req.password, user[0]):
        raise HTTPException(status_code=401, detail="invalid username or password")
    role = user[1]
    payload = {"sub": req.username, "role": role, "exp": int(time.time()) + TOKEN_TTL}
    token = jwt.encode(payload, JWT_SECRET, algorithm=JWT_ALG)
    return {"access_token": token, "token_type": "bearer", "role": role}


@app.get("/api/v1/devices")
def list_devices(user: dict = Depends(current_user)):
    with devices_lock:
        return [
            {"device_id": d["device_id"], "type": d["type"], "room": d["room"],
             "status": device_status(d), "last_seen": d["last_seen"]}
            for d in sorted(devices.values(), key=lambda x: x["device_id"])
        ]


@app.get("/api/v1/readings")
def get_readings(
    device_id: str,
    from_: int | None = Query(None, alias="from"),
    to: int | None = None,
    limit: int = Query(1000, ge=1, le=10000),
    cursor: str | None = None,
    user: dict = Depends(current_user),
):
    with devices_lock:
        known = device_id in devices
    if not known:
        raise HTTPException(status_code=404, detail="unknown device")
    cur = None
    if cursor:
        try:
            cur = int(cursor)
        except ValueError:
            raise HTTPException(status_code=422, detail="bad cursor")
    items, nxt = store.query_readings(device_id, from_, to, cur, limit)
    return {"items": items, "next": nxt}


@app.get("/api/v1/alerts")
def get_alerts(
    from_: int | None = Query(None, alias="from"),
    to: int | None = None,
    user: dict = Depends(current_user),
):
    return {"items": store.query_alerts(from_, to)}


@app.get("/api/v1/events")
async def events(token: str | None = None):
    # SSE 는 ?token= 으로만 인증한다 (EventSource 는 헤더를 못 붙인다)
    if not token:
        raise HTTPException(status_code=401, detail="missing token")
    decode_token(token)

    async def stream():
        q = broadcaster.subscribe()
        try:
            yield ": connected\n\n"
            while True:
                try:
                    event, data = await asyncio.wait_for(q.get(), timeout=SSE_PING_SEC)
                except asyncio.TimeoutError:
                    yield ": ping\n\n"  # 주석 줄: 연결이 살아 있음을 알리는 용도
                    continue
                body = json.dumps(data, ensure_ascii=False, separators=(",", ":"))
                yield f"event: {event}\ndata: {body}\n\n"
        finally:
            broadcaster.unsubscribe(q)  # 연결이 끊기면 큐 정리

    return StreamingResponse(stream(), media_type="text/event-stream",
                             headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no"})


# 확인용 (계약서에 없는 추가 API): 받은 수 · 버린 수 · 저장된 수
@app.get("/api/v1/stats")
def get_stats(user: dict = Depends(current_user)):
    with devices_lock:
        s = dict(stats)
    s["stored"] = store.count_readings()
    return s