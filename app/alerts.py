"""계약서 5절: 경보 판정. 구간(episode) 하나에 경보 하나."""
import math
import threading
import time
import uuid

# 기기 종류 → 경보 type (door 는 따로 처리)
ALERT_OF_TYPE = {
    "env": "overheat",
    "co2": "co2_high",
    "power": "overload",
    "occupancy": "over_capacity",
    "imu": "fall",
}
MERGE_MS = 60_000        # 구간이 끝나고 60초 안에 다시 만족하면 같은 구간
DOOR_OPEN_MS = 120_000   # 문이 120초 넘게 열려 있으면 경보


def now_ms() -> int:
    return int(time.time() * 1000)


def condition(dtype: str, data: dict):
    """조건을 만족하면 경보 메시지 문자열, 아니면 None."""
    try:
        if dtype == "env":
            v = data["temperature"]
            return f"온도 {v}°C" if v >= 30.0 else None
        if dtype == "co2":
            v = data["co2"]
            return f"CO2 {v}ppm" if v >= 2500 else None
        if dtype == "power":
            v = data["power"]
            return f"전력 {v}W" if v >= 600 else None
        if dtype == "occupancy":
            c, cap = data["count"], data["capacity"]
            return f"인원 {c}/{cap}" if c > cap else None
        if dtype == "imu":
            peak = max(math.sqrt(r[0] ** 2 + r[1] ** 2 + r[2] ** 2) for r in data["samples"])
            return f"가속도 {peak:.2f}g" if peak >= 2.5 else None
    except (KeyError, TypeError, IndexError, ValueError):
        return None
    return None


class AlertEngine:
    def __init__(self, store):
        self.store = store
        self.lock = threading.Lock()
        # (device_id, type) → {"active": 구간 진행 중인가, "last_end": 마지막 구간이 끝난 시각}
        self.state: dict = {}
        # door device_id → {"t_open": 처음 열린 시각, "room": 방, "alerted": 경보 냈는가}
        self.door_open: dict = {}
        self.listeners = []  # 새 경보가 생기면 부를 함수들 (SSE 단계에서 사용)

    # ── 측정값이 올 때마다 (MQTT 스레드) ───────────────
    def on_reading(self, device_id: str, dtype: str, room: str, data: dict, t: int):
        with self.lock:
            if dtype == "door":
                self._on_door(device_id, room, data, t)
                return
            atype = ALERT_OF_TYPE.get(dtype)
            if atype is None:
                return
            msg = condition(dtype, data)
            key = (device_id, atype)
            st = self.state.get(key)

            if msg is not None:                       # 조건 만족
                if st is not None and st["active"]:
                    return                            # 이미 진행 중인 구간
                if st is not None and st["last_end"] is not None and t - st["last_end"] <= MERGE_MS:
                    st["active"] = True               # 60초 안 재발 → 같은 구간, 경보 없음
                    return
                self.state[key] = {"active": True, "last_end": None}
                self._create(atype, device_id, room, t, msg)
            else:                                     # 조건 불만족
                if st is not None and st["active"]:
                    st["active"] = False
                    st["last_end"] = t                # 구간 끝

    def _on_door(self, device_id: str, room: str, data: dict, t: int):
        state = data.get("state")
        if state == "open":
            # 이미 열려 있으면 처음 열린 시각을 유지한다
            self.door_open.setdefault(device_id, {"t_open": t, "room": room, "alerted": False})
        elif state == "closed":
            info = self.door_open.pop(device_id, None)
            if info is not None and info["alerted"]:
                st = self.state.get((device_id, "door_open_long"))
                if st is not None:
                    st["active"] = False
                    st["last_end"] = t                # 문이 닫힌 시각 = 구간 끝

    # ── 1초마다 (타이머 스레드): 문 열림 120초 검사 ─────────
    def tick(self):
        t = now_ms()
        with self.lock:
            for device_id, info in self.door_open.items():
                if info["alerted"] or t - info["t_open"] < DOOR_OPEN_MS:
                    continue
                info["alerted"] = True
                start = info["t_open"] + DOOR_OPEN_MS
                key = (device_id, "door_open_long")
                st = self.state.get(key)
                if st is not None and st["last_end"] is not None and start - st["last_end"] <= MERGE_MS:
                    st["active"] = True               # 60초 안 재발 → 같은 구간
                    continue
                self.state[key] = {"active": True, "last_end": None}
                self._create("door_open_long", device_id, info["room"], start, "문 120초 이상 열림")

    # ── 경보 1건 만들기 ─────────────────────────────
    def _create(self, atype: str, device_id: str, room: str, started_at: int, message: str):
        alert = {
            "alert_id": f"a-{uuid.uuid4().hex[:12]}",
            "type": atype,
            "device_id": device_id,
            "room": room,
            "started_at": int(started_at),
            "created_at": now_ms(),
            "message": message,
        }
        self.store.add_alert(alert)
        print(f"[alert] {atype} {device_id} {room} {message}", flush=True)
        for fn in self.listeners:
            try:
                fn(alert)
            except Exception as e:
                print(f"[alert] 알림 오류: {e!r}", flush=True)