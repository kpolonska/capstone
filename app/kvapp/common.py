"""Shared HTTP helpers."""

import json
from http.server import BaseHTTPRequestHandler


class Base(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, fmt, *args):
        return

    def reply(self, status, body=b"",
              ctype="application/octet-stream",
              head=False, headers=None):

        self.send_response(status)
        self.send_header("Content-Type", ctype)
        self.send_header("Content-Length", str(len(body)))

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