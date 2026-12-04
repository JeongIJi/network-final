"""계약서 4절: 측정값 메시지 검증. 통과하면 dict, 아니면 None."""
import json
import math

# 필드별 허용 범위 (계약서 4절 표)
RANGES = {
    "temperature": (-40, 85),
    "humidity": (0, 100),
    "co2": (0, 10000),
    "count": (0, 1000),
    "capacity": (0, 1000),
    "power": (0, 20000),
    "energy": (0, float("inf")),
}


def is_num(v) -> bool:
    """숫자인가? (True/False 는 파이썬에서 int 로 취급되므로 제외)"""
    return isinstance(v, (int, float)) and not isinstance(v, bool) and math.isfinite(v)


def valid_data(dtype: str, data: dict) -> bool:
    """data 의 값이 종류별 규칙에 맞는가."""
    if dtype == "door":
        return data.get("state") in ("open", "closed")
    if dtype == "vent":
        return data.get("state") in ("on", "off")
    if dtype == "imu":
        samples = data.get("samples")
        if not isinstance(samples, list) or not samples:
            return False
        for r in samples:
            if not isinstance(r, list) or len(r) < 6 or not all(is_num(x) for x in r):
                return False
            if any(abs(x) > 16 for x in r[:3]):      # 가속도
                return False
            if any(abs(x) > 2000 for x in r[3:6]):   # 자이로
                return False
        return True
    # env · co2 · occupancy · power
    if not data:
        return False
    for key, value in data.items():
        if key in RANGES:
            if not is_num(value):
                return False
            lo, hi = RANGES[key]
            if not lo <= value <= hi:
                return False
    return True


def parse_and_validate(dtype: str, payload: bytes):
    """JSON 해석 + 필수 필드 + 범위 검사. 하나라도 틀리면 None."""
    try:
        m = json.loads(payload)
    except ValueError:  # JSON 이 아님 (글자 깨짐 포함)
        return None
    if not isinstance(m, dict):
        return None
    if any(k not in m for k in ("device_id", "seq", "ts", "data")):
        return None
    if not is_num(m["seq"]) or not is_num(m["ts"]) or not isinstance(m["data"], dict):
        return None
    if not valid_data(dtype, m["data"]):
        return None
    return m