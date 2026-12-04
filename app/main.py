import json
import os
import secrets
import threading
import time
from contextlib import asynccontextmanager

import jwt
import paho.mqtt.client as mqtt
from fastapi import Depends, FastAPI, HTTPException
from fastapi.security import HTTPAuthorizationCredentials, HTTPBearer
from pydantic import BaseModel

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


def now_ms() -> int:
    """서버 기준 현재 시각(밀리초)."""
    return int(time.time() * 1000)


# ── 기기 목록 (메모리) ─────────────────────────────
# device_id → {"device_id", "type", "room", "last_status", "last_seen"}
devices: dict[str, dict] = {}
devices_lock = threading.Lock()  # paho 스레드와 API 스레드가 함께 쓰므로 잠금
stats = {"received": 0, "bad_json": 0}


def register_device(room: str, dtype: str, device_id: str) -> dict:
    """처음 보는 기기면 목록에 추가하고, 그 기기의 항목을 돌려준다."""
    d = devices.get(device_id)
    if d is None:
        d = {"device_id": device_id, "type": dtype, "room": room,
             "last_status": None, "last_seen": None}
        devices[device_id] = d
    else:
        d["room"] = room  # 방이 바뀌어도 최신 토픽 기준으로 맞춘다
    return d


# ── MQTT 콜백 (paho 스레드에서 실행됨) ──────────────
def on_connect(client, userdata, flags, reason_code, properties):
    if reason_code.is_failure:
        print(f"[mqtt] 접속 실패: {reason_code}", flush=True)
        return
    # 재접속할 때마다 다시 구독해야 하므로 여기서 구독한다
    client.subscribe(f"{PREFIX}/#", qos=1)
    print(f"[mqtt] 접속 성공, 구독: {PREFIX}/#", flush=True)


def on_message(client, userdata, msg):
    try:
        handle_message(msg.topic, msg.payload)
    except Exception as e:  # 메시지 하나 때문에 수신이 멈추지 않도록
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

    with devices_lock:
        stats["received"] += 1
        d = register_device(room, dtype, device_id)

        if tail is None:
            # 측정값: 지금은 JSON 인지만 확인 (검증·저장은 다음 단계)
            try:
                json.loads(payload)
            except ValueError:
                stats["bad_json"] += 1
                return
            d["last_seen"] = t
        elif tail == "status":
            d["last_status"] = payload.decode("utf-8", "replace").strip()
        # cmd · ack 는 나중 단계에서 처리


def device_status(d: dict) -> str:
    """지금은 online / offline 만 판정 (stale 은 다음 단계)."""
    if d["last_status"] == "offline":
        return "offline"
    return "online"


# ── MQTT 시작·종료 ────────────────────────────────
mqtt_client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2,
                          client_id=f"bridge-{secrets.token_hex(4)}")


@asynccontextmanager
async def lifespan(app: FastAPI):
    mqtt_client.username_pw_set(MQTT_USER, MQTT_PW)
    mqtt_client.on_connect = on_connect
    mqtt_client.on_message = on_message
    mqtt_client.reconnect_delay_set(min_delay=1, max_delay=5)
    # connect_async + loop_start: 브로커가 아직 안 떠 있어도 뒤에서 계속 재시도한다
    mqtt_client.connect_async(MQTT_HOST, MQTT_PORT, keepalive=30)
    mqtt_client.loop_start()
    yield
    mqtt_client.loop_stop()
    mqtt_client.disconnect()


app = FastAPI(lifespan=lifespan)


# ── 인증 ─────────────────────────────────────────
class LoginRequest(BaseModel):
    username: str
    password: str


bearer = HTTPBearer(auto_error=False)


def decode_token(token: str) -> dict:
    """토큰을 풀어 내용을 돌려준다. 위조·만료·형식 오류면 401."""
    try:
        payload = jwt.decode(token, JWT_SECRET, algorithms=[JWT_ALG])
    except jwt.PyJWTError:
        raise HTTPException(status_code=401, detail="invalid token")
    if payload.get("role") not in ("viewer", "manager"):
        raise HTTPException(status_code=401, detail="invalid token")
    return payload


def current_user(cred: HTTPAuthorizationCredentials | None = Depends(bearer)) -> dict:
    """Authorization: Bearer <토큰> 을 검사한다. 없으면 401."""
    if cred is None:
        raise HTTPException(status_code=401, detail="missing token")
    return decode_token(cred.credentials)


def manager_only(user: dict = Depends(current_user)) -> dict:
    """manager 만 통과. viewer 면 403."""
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