from __future__ import annotations

import socket
import socketserver
import time
from typing import Callable

from .governor import Governor
from .metrics import LatencyTracker


class _Handler(socketserver.StreamRequestHandler):
    def handle(self) -> None:
        server: "EcoServer" = self.server  # type: ignore[assignment]
        for raw in self.rfile:
            line = raw.decode("utf-8", "replace").strip()
            if not line:
                continue
            start = time.perf_counter()
            server.governor.record_activity()
            response = server.dispatch(line)
            elapsed = time.perf_counter() - start
            server.latency.record(elapsed)
            if not server.governor.is_recovered():
                server.governor.mark_recovered()
            self.wfile.write((response + "\n").encode("utf-8"))
            self.wfile.flush()


class EcoServer(socketserver.ThreadingTCPServer):
    allow_reuse_address = True
    daemon_threads = True

    def __init__(
        self,
        governor: Governor,
        host: str = "127.0.0.1",
        port: int = 0,
        dispatch: Callable[[str], str] | None = None,
        latency: LatencyTracker | None = None,
    ) -> None:
        super().__init__((host, port), _Handler)
        self.governor = governor
        self.latency = latency or LatencyTracker()
        self.dispatch = dispatch or (lambda line: "PONG" if line == "PING" else "OK")

    @property
    def address(self) -> tuple[str, int]:
        return self.server_address  # type: ignore[return-value]

    def serve_in_thread(self) -> None:
        import threading

        thread = threading.Thread(
            target=self.serve_forever, name="eco-server", daemon=True
        )
        thread.start()


def send_request(host: str, port: int, payload: str = "PING", timeout: float = 2.0) -> str:
    with socket.create_connection((host, port), timeout=timeout) as conn:
        conn.sendall((payload + "\n").encode("utf-8"))
        with conn.makefile("r", encoding="utf-8") as reader:
            return reader.readline().strip()
