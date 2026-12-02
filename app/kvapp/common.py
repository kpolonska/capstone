"""Shared HTTP helpers and request instrumentation."""

import json
import time
import uuid

from http.server import BaseHTTPRequestHandler


class Base(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"
    metrics = None
    node_type = "unknown"

    def log_message(self, fmt, *args):
        return

    def handle_one_request(self):
        self.request_started = None
        self.response_status = None
        self.trace_id = None
        self.operation = None

        try:
            super().handle_one_request()
        finally:
            if (
                self.request_started is not None
                and self.operation is not None
            ):
                duration = (
                    time.perf_counter() - self.request_started
                )

                status = self.response_status or 500

                if self.metrics is not None:
                    self.metrics.observe_request(
                        self.operation,
                        status,
                        duration,
                    )

                print(json.dumps({
                    "timestamp": time.time(),
                    "event": "http_request",
                    "node_type": self.node_type,
                    "trace_id": self.trace_id,
                    "operation": self.operation,
                    "status": status,
                    "duration_ms": round(duration * 1000, 3),
                }), flush=True)

    def parse_request(self):
        self.request_started = time.perf_counter()

        if not super().parse_request():
            return False

        incoming_trace = self.headers.get("X-Trace-ID")

        try:
            self.trace_id = str(uuid.UUID(incoming_trace))
        except (ValueError, TypeError, AttributeError):
            self.trace_id = str(uuid.uuid4())

        self.operation = self.classify_operation()

        return True

    def classify_operation(self):
        path = self.path.split("?", 1)[0]

        is_item_request = (
            path.startswith("/data/")
            or (
                path.startswith("/tables/")
                and "/items/" in path
            )
        )

        if not is_item_request:
            return None

        return {
            "GET": "READ",
            "HEAD": "EXISTS",
            "PUT": "WRITE",
            "DELETE": "DELETE",
        }.get(self.command, "OTHER")

    def send_response(self, code, message=None):
        self.response_status = code
        super().send_response(code, message)

    def reply(self, status, body=b"",
              ctype="application/octet-stream",
              head=False, headers=None):

        self.send_response(status)
        self.send_header("Content-Type", ctype)
        self.send_header("Content-Length", str(len(body)))

        if self.trace_id is not None:
            self.send_header("X-Trace-ID", self.trace_id)

        for name, value in (headers or {}).items():
            self.send_header(name, str(value))

        self.end_headers()

        if not head and body:
            self.wfile.write(body)

    def reply_json(self, status, obj, head=False, headers=None):
        self.reply(
            status,
            json.dumps(obj).encode(),
            "application/json",
            head,
            headers,
        )

    def read_body(self):
        length = int(self.headers.get("Content-Length") or 0)
        return self.rfile.read(length) if length else b""
