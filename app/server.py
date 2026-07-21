"""Health and metrics HTTP endpoints (stdlib only)."""

from __future__ import annotations

import logging
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

from .metrics import Metrics

log = logging.getLogger("s3guard.server")


class _Handler(BaseHTTPRequestHandler):
    metrics: Metrics = None  # set by serve()
    ready = threading.Event()

    def do_GET(self):
        if self.path == "/healthz":
            self._respond(200, "ok\n")
        elif self.path == "/readyz":
            if self.ready.is_set():
                self._respond(200, "ready\n")
            else:
                self._respond(503, "not ready\n")
        elif self.path == "/metrics":
            self._respond(200, self.metrics.render(),
                          content_type="text/plain; version=0.0.4")
        else:
            self._respond(404, "not found\n")

    def _respond(self, code: int, body: str, content_type: str = "text/plain"):
        data = body.encode("utf-8")
        self.send_response(code)
        self.send_header("Content-Type", content_type)
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def log_message(self, fmt, *args):  # route access logs through logging
        log.debug("%s %s", self.address_string(), fmt % args)


def serve(metrics: Metrics, port: int) -> tuple[ThreadingHTTPServer, threading.Event]:
    """Start the HTTP server in a daemon thread.

    Returns the server and the readiness event; set the event after the first
    completed guard tick.
    """
    handler = type("Handler", (_Handler,), {"metrics": metrics,
                                            "ready": threading.Event()})
    server = ThreadingHTTPServer(("0.0.0.0", port), handler)
    thread = threading.Thread(target=server.serve_forever, name="http", daemon=True)
    thread.start()
    log.info("http server listening on :%d (/healthz /readyz /metrics)", port)
    return server, handler.ready
