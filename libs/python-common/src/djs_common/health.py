"""Health endpoints for Kubernetes probes, on DJS_HEALTH_PORT (0 means off).

/healthz says the process is still working: every loop that reports here has done so
recently. It never checks Postgres, Kafka or Redis, because restarting a worker cannot fix
them. /readyz says the process has started and is not stopping.
"""

import asyncio
import time


class Health:
    def __init__(self, stale_seconds: float = 30):
        self.stale_seconds = stale_seconds
        self.ready = False
        self._beats: dict[str, float] = {}

    def beat(self, loop: str) -> None:
        self._beats[loop] = time.monotonic()

    def live(self) -> bool:
        now = time.monotonic()
        return all(now - at < self.stale_seconds for at in self._beats.values())

    async def serve(self, port: int) -> asyncio.Server | None:
        if not port:
            return None
        return await asyncio.start_server(self._answer, "0.0.0.0", port)

    async def _answer(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        try:
            request = await asyncio.wait_for(reader.readline(), 2)
            path = request.split()[1].decode() if len(request.split()) > 1 else ""
            ok = {"/healthz": self.live, "/readyz": lambda: self.ready and self.live()}.get(path)
            status = "404 Not Found" if ok is None else "200 OK" if ok() else "503 Unavailable"
            writer.write(
                f"HTTP/1.1 {status}\r\nContent-Length: 0\r\nConnection: close\r\n\r\n".encode()
            )
            await writer.drain()
        except (TimeoutError, ConnectionError):
            pass
        finally:
            writer.close()
