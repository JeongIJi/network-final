import os
import secrets
import time

import jwt
from fastapi import Depends, FastAPI, HTTPException
from fastapi.security import HTTPAuthorizationCredentials, HTTPBearer
from pydantic import BaseModel

app = FastAPI()

# ── 설정 ─────────────────────────────────────────
JWT_SECRET = os.environ.get("JWT_SECRET") or secrets.token_hex(32)
JWT_ALG = "HS256"
TOKEN_TTL = 3600  # 토큰 유효 시간(초)

USERS = {
    "viewer": (os.environ.get("VIEWER_PW", ""), "viewer"),
    "manager": (os.environ.get("MANAGER_PW", ""), "manager"),
}


class LoginRequest(BaseModel):
    username: str
    password: str


# ── 토큰 검사 ────────────────────────────────────
# auto_error=False: 헤더가 없을 때 FastAPI가 403을 내지 않고 None을 넘기게 한다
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


# 임시: 기기 목록 (나중에 실제 데이터로 채움)
@app.get("/api/v1/devices")
def list_devices(user: dict = Depends(current_user)):
    return []