"""SQLite 저장소. 측정값 쓰기는 전용 스레드 하나가 모아서 한 번에 처리한다."""
import json
import os
import queue
import sqlite3
import threading
import time

DB_PATH = os.environ.get("DB_PATH", "/data/app.db")

SCHEMA = """
CREATE TABLE IF NOT EXISTS readings (
    device_id   TEXT    NOT NULL,
    seq         INTEGER NOT NULL,
    ts          INTEGER NOT NULL,
    received_at INTEGER NOT NULL,
    data        TEXT    NOT NULL,
    PRIMARY KEY (device_id, seq)
);
CREATE TABLE IF NOT EXISTS alerts (
    alert_id    TEXT    PRIMARY KEY,
    type        TEXT    NOT NULL,
    device_id   TEXT    NOT NULL,
    room        TEXT    NOT NULL,
    started_at  INTEGER NOT NULL,
    created_at  INTEGER NOT NULL,
    message     TEXT    NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_alerts_created ON alerts (created_at);
"""


class Store:
    def __init__(self, path: str = DB_PATH):
        self.path = path
        self.q: queue.Queue = queue.Queue()
        os.makedirs(os.path.dirname(path), exist_ok=True)
        conn = self._connect()
        conn.executescript(SCHEMA)
        conn.commit()
        conn.close()
        threading.Thread(target=self._writer, daemon=True).start()

    def _connect(self) -> sqlite3.Connection:
        conn = sqlite3.connect(self.path, timeout=10)
        conn.execute("PRAGMA journal_mode=WAL")
        conn.execute("PRAGMA synchronous=NORMAL")
        return conn

    # ── 측정값 쓰기 ────────────────────────────────
    def add_reading(self, device_id, seq, ts, received_at, data):
        self.q.put((device_id, seq, ts, received_at,
                    json.dumps(data, separators=(",", ":"), ensure_ascii=False)))

    def _writer(self):
        conn = self._connect()
        while True:
            batch = [self.q.get()]
            deadline = time.time() + 0.2
            while len(batch) < 5000:
                left = deadline - time.time()
                if left <= 0:
                    break
                try:
                    batch.append(self.q.get(timeout=left))
                except queue.Empty:
                    break
            try:
                conn.executemany(
                    "INSERT OR IGNORE INTO readings VALUES (?, ?, ?, ?, ?)", batch)
                conn.commit()
            except Exception as e:
                print(f"[db] 저장 오류: {e!r}", flush=True)

    # ── 측정값 읽기 ────────────────────────────────
    def query_readings(self, device_id, frm, to, cursor, limit):
        sql = "SELECT seq, ts, received_at, data FROM readings WHERE device_id = ?"
        args: list = [device_id]
        if cursor is not None:
            sql += " AND seq > ?"
            args.append(cursor)
        if frm is not None:
            sql += " AND received_at >= ?"
            args.append(frm)
        if to is not None:
            sql += " AND received_at <= ?"
            args.append(to)
        sql += " ORDER BY seq LIMIT ?"
        args.append(limit + 1)

        conn = self._connect()
        try:
            rows = conn.execute(sql, args).fetchall()
        finally:
            conn.close()

        more = len(rows) > limit
        rows = rows[:limit]
        items = [{"device_id": device_id, "seq": r[0], "ts": r[1],
                  "received_at": r[2], "data": json.loads(r[3])} for r in rows]
        nxt = str(rows[-1][0]) if more and rows else None
        return items, nxt

    def count_readings(self) -> int:
        conn = self._connect()
        try:
            return conn.execute("SELECT COUNT(*) FROM readings").fetchone()[0]
        finally:
            conn.close()

    # ── 경보 (드물게 생기므로 바로 저장) ─────────────────
    def add_alert(self, a: dict):
        conn = self._connect()
        try:
            conn.execute(
                "INSERT INTO alerts VALUES (?, ?, ?, ?, ?, ?, ?)",
                (a["alert_id"], a["type"], a["device_id"], a["room"],
                 a["started_at"], a["created_at"], a["message"]))
            conn.commit()
        finally:
            conn.close()

    def query_alerts(self, frm, to):
        sql = ("SELECT alert_id, type, device_id, room, started_at, created_at, message "
               "FROM alerts WHERE 1=1")
        args: list = []
        if frm is not None:
            sql += " AND created_at >= ?"
            args.append(frm)
        if to is not None:
            sql += " AND created_at <= ?"
            args.append(to)
        sql += " ORDER BY created_at"
        conn = self._connect()
        try:
            rows = conn.execute(sql, args).fetchall()
        finally:
            conn.close()
        keys = ("alert_id", "type", "device_id", "room", "started_at", "created_at", "message")
        return [dict(zip(keys, r)) for r in rows]
    