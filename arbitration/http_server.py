"""HTTP API for the conflict-arbitration engine.

Endpoints:
  POST /writes            submit one candidate write (idempotent)
  POST /confirm           confirm a case now -> decision
  GET  /cases/<case_id>   case status or confirmed decision

Error mapping: unknown case -> 404, sealed case or write_id reuse
with a different payload -> 409, invalid input -> 400.
"""

from __future__ import annotations

import json
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any, Tuple
from urllib.parse import unquote, urlparse

from .engine import (
    CaseNotFoundError,
    CaseSealedError,
    ConflictArbitrationEngine,
    DuplicateWriteIdError,
)
from .policy import PolicyError


def _error_status(exc: Exception) -> int:
    if isinstance(exc, CaseNotFoundError):
        return 404
    if isinstance(exc, (CaseSealedError, DuplicateWriteIdError)):
        return 409
    if isinstance(exc, (PolicyError, ValueError, KeyError, TypeError)):
        return 400
    return 500


def make_handler(engine: ConflictArbitrationEngine):
    class ArbitrationHandler(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"

        def log_message(self, *args: Any) -> None:
            pass

        def _send(self, status: int, body: dict) -> None:
            data = json.dumps(body, ensure_ascii=False).encode("utf-8")
            self.send_response(status)
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Content-Length", str(len(data)))
            self.end_headers()
            self.wfile.write(data)

        def _read_json(self) -> dict:
            length = int(self.headers.get("Content-Length") or 0)
            raw = self.rfile.read(length) if length else b"{}"
            return json.loads(raw.decode("utf-8") or "{}")

        def _handle(self, method: str) -> None:
            path = (urlparse(self.path).path.rstrip("/") or "/")
            try:
                if method == "POST" and path == "/writes":
                    body = self._read_json()
                    admission = engine.submit_write(
                        business_key=body["business_key"],
                        write_id=body["write_id"],
                        cluster=body["cluster"],
                        op=body.get("op", "UPSERT"),
                        payload=body.get("payload"),
                        causal_generation=int(body.get("causal_generation", 0)),
                        event_time_ms=int(body.get("event_time_ms", 0)),
                        logical_clock=int(body.get("logical_clock", 0)),
                        revision=int(body.get("revision", 0)),
                    )
                    self._send(200, dict(admission.__dict__, ok=True))
                elif method == "POST" and path == "/confirm":
                    body = self._read_json()
                    decision = engine.confirm(body["case_id"])
                    self._send(200, {"ok": True, "decision": decision.to_dict()})
                elif method == "GET" and path.startswith("/cases/"):
                    case_id = unquote(path[len("/cases/"):])
                    status = engine.case_status(case_id)
                    if status["confirmed"]:
                        status["decision"] = engine.get_decision(case_id).to_dict()
                    self._send(200, status)
                elif method == "GET" and path == "/stats":
                    self._send(200, engine.stats())
                else:
                    self._send(404, {"ok": False, "error": "not found"})
            except Exception as exc:
                self._send(_error_status(exc), {"ok": False, "error": str(exc), "type": type(exc).__name__})

        def do_POST(self) -> None:
            self._handle("POST")

        def do_GET(self) -> None:
            self._handle("GET")

    return ArbitrationHandler


def serve(engine: ConflictArbitrationEngine, host: str = "127.0.0.1", port: int = 0) -> Tuple[ThreadingHTTPServer, int]:
    server = ThreadingHTTPServer((host, port), make_handler(engine))
    return server, server.server_address[1]
