import os
import secrets
import time

import jwt
from fastapi import FastAPI, HTTPException
from pydantic import BaseModel

app = FastAPI()

# ── 설정 ─────────────────────────────────────────
# JWT 서명 키: 환경 변수가 비어 있으면 시작할 때 무작위로 만든다
JWT_SECRET = os.environ.get("JWT_SECRET") or secrets.token_hex(32)
JWT_ALG = "HS256"
TOKEN_TTL = 3600  # 토큰 유효 시간(초) = 1시간

# 계정: 아이디 → (비밀번호, 역할). 비밀번호는 환경 변수에서 읽는다
USERS = {
    "viewer": (os.environ.get("VIEWER_PW", ""), "viewer"),
    "manager": (os.environ.get("MANAGER_PW", ""), "manager"),
}


# ── 요청 본문 형식 ────────────────────────────────
class LoginRequest(BaseModel):
    username: str
    password: str


# ── API ──────────────────────────────────────────
@app.get("/api/v1/health")
def health():
    return {"status": "ok"}


@app.post("/api/v1/auth/login")
def login(req: LoginRequest):
    user = USERS.get(req.username)
    # 없는 아이디, 비밀번호가 비어 있음, 비밀번호 불일치 → 401
    if user is None or not user[0] or not secrets.compare_digest(req.password, user[0]):
        raise HTTPException(status_code=401, detail="invalid username or password")

    role = user[1]
    payload = {
        "sub": req.username,
        "role": role,
        "exp": int(time.time()) + TOKEN_TTL,
    }
    token = jwt.encode(payload, JWT_SECRET, algorithm=JWT_ALG)
    return {"access_token": token, "token_type": "bearer", "role": role}