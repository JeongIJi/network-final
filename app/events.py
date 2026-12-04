"""SSE 방송: 어느 스레드에서든 publish() 하면, 연결된 모든 클라이언트 큐에 넣는다."""
import asyncio


class Broadcaster:
    def __init__(self):
        self.loop: asyncio.AbstractEventLoop | None = None  # FastAPI 의 이벤트 루프
        self.queues: set[asyncio.Queue] = set()             # 연결마다 큐 하나

    def bind(self, loop: asyncio.AbstractEventLoop):
        """앱이 시작될 때 이벤트 루프를 기억해 둔다."""
        self.loop = loop

    # ── asyncio 쪽 (SSE 연결) ───────────────────────
    def subscribe(self) -> asyncio.Queue:
        q: asyncio.Queue = asyncio.Queue(maxsize=1000)
        self.queues.add(q)
        return q

    def unsubscribe(self, q: asyncio.Queue):
        self.queues.discard(q)

    # ── 아무 스레드에서나 (paho · 타이머) ───────────────
    def publish(self, event: str, data: dict):
        loop = self.loop
        if loop is None or loop.is_closed():
            return
        try:
            # 다른 스레드에서 asyncio 큐를 직접 건드리면 안 되므로 루프에 맡긴다
            loop.call_soon_threadsafe(self._fanout, event, data)
        except RuntimeError:
            pass  # 앱 종료 중

    def _fanout(self, event: str, data: dict):
        """이벤트 루프 스레드에서 실행된다."""
        for q in list(self.queues):
            try:
                q.put_nowait((event, data))
            except asyncio.QueueFull:
                pass  # 느린 클라이언트: 넘치는 이벤트는 버린다 (서버가 멈추지 않게)