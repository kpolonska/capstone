"""Coordinator: public REST API on port 8080 with quorum reads."""

import json
import threading
import urllib.error
import urllib.request

from concurrent.futures import ThreadPoolExecutor
from http.server import ThreadingHTTPServer
from urllib.parse import quote, unquote

from .common import Base
from .metrics import Metrics
from .ring import Ring
from .write_gate import WriteGate

PORT = 8080
SHARD_TIMEOUT = 3

N = 3
W = 1
R = 3


def make_handler(ring, shards, tables, lock, write_gate=None):
    registry = Metrics()

    if write_gate is None:
        write_gate = WriteGate()

    class CoordinatorHandler(Base):
        metrics = registry
        node_type = "coordinator"

        def _forward(self, shard_url, pkey, method, body=None):
            req = urllib.request.Request(
                f"{shard_url}/data/{quote(pkey, safe='')}",
                data=body,
                method=method,
                headers={"X-Trace-ID": self.trace_id},
            )

            try:
                with urllib.request.urlopen(
                    req, timeout=SHARD_TIMEOUT
                ) as response:

                    version = response.headers.get("X-Version")
                    timestamp = response.headers.get(
                        "X-Record-Timestamp", "0"
                    )

                    return (
                        response.status,
                        response.read() if method == "GET" else b"",
                        int(version) if version is not None else None,
                        int(timestamp),
                    )

            except urllib.error.HTTPError as e:
                with e:
                    version = e.headers.get("X-Version")
                    timestamp = e.headers.get(
                        "X-Record-Timestamp", "0"
                    )

                    try:
                        return (
                            e.code,
                            b"",
                            int(version) if version is not None else None,
                            int(timestamp),
                        )
                    except ValueError:
                        return 503, b"", None, None

            except (urllib.error.URLError, OSError, ValueError):
                return 503, b"", None, None

        def _write(self, replicas, pkey, method, body):
            leaders = [
                replica
                for replica in replicas
                if replica["role"] == "leader"
            ]

            if len(leaders) != W:
                return 503, b"", None, None

            return self._forward(
                leaders[0]["url"],
                pkey,
                method,
                body,
            )

        def _quorum_read(self, replicas, pkey, method):
            if len(replicas) != N:
                return 503, b"", None, None

            with ThreadPoolExecutor(max_workers=N) as executor:
                futures = [
                    executor.submit(
                        self._forward,
                        replica["url"],
                        pkey,
                        method,
                    )
                    for replica in replicas
                ]

                responses = []

                for future in futures:
                    try:
                        responses.append(future.result())
                    except Exception:
                        responses.append((503, b"", None, None))

            valid = [
                response
                for response in responses
                if response[0] in (200, 404)
                and response[2] is not None
                and response[2] >= 0
                and response[3] is not None
                and response[3] >= 0
            ]

            if len(valid) < R:
                return 503, b"", None, None

            return max(
                valid,
                key=lambda response: (response[3], response[2]),
            )

        def _write_unavailable(self, head=False):
            return self.reply_json(
                503,
                {
                    "error": (
                        "Writes temporarily unavailable: "
                        "migration queue full or waiting timeout"
                    )
                },
                head,
                headers={"Retry-After": "1"},
            )

        def _create_table(self, table, head=False):
            if not write_gate.begin_write():
                return self._write_unavailable(head)

            try:
                with lock:
                    tables.add(table)
            finally:
                write_gate.end_write()

            return self.reply_json(
                200, {"table": table}, head
            )

        def _item_request(self, table, key, body, head=False):
            method = self.command

            if method not in ("PUT", "DELETE", "GET", "HEAD"):
                return self.reply_json(
                    405, {"error": "method not allowed"}, head
                )

            is_write = method in ("PUT", "DELETE")

            if is_write and not write_gate.begin_write():
                return self._write_unavailable(head)

            try:
                pkey = f"{table}/{key}"

                # Resolve ownership only after write admission.
                with lock:
                    exists = table in tables

                    if exists:
                        try:
                            shard_id = ring.lookup(pkey.encode())

                            replicas = [
                                dict(replica)
                                for replica in shards[shard_id].values()
                            ]

                        except LookupError:
                            shard_id = None
                            replicas = []

                if not exists:
                    return self.reply_json(
                        404, {"error": "no such table"}, head
                    )

                if shard_id is None:
                    return self.reply_json(
                        503,
                        {"error": "no shards registered"},
                        head,
                    )

                if is_write:
                    status, data, version, timestamp = self._write(
                        replicas,
                        pkey,
                        method,
                        body,
                    )

                else:
                    status, data, version, timestamp = self._quorum_read(
                        replicas,
                        pkey,
                        method,
                    )

            finally:
                if is_write:
                    write_gate.end_write()

            if status == 503:
                return self.reply_json(
                    503,
                    {
                        "error": (
                            f"Shard {shard_id}: "
                            "required replicas unavailable"
                        )
                    },
                    head,
                )

            headers = (
                {
                    "X-Version": version,
                    "X-Record-Timestamp": timestamp,
                }
                if version is not None
                else None
            )

            if method == "GET" and status == 200:
                return self.reply(
                    200,
                    data,
                    head=head,
                    headers=headers,
                )

            if method in ("HEAD", "DELETE", "PUT"):
                return self.reply(
                    status,
                    b"",
                    head=head,
                    headers=headers,
                )

            return self.reply_json(
                status,
                {"error": "no such item"},
                head,
                headers=headers,
            )

        def _route(self, head=False):
            path = self.path.split("?", 1)[0]
            parts = path.split("/", 4)

            if self.command == "GET" and path == "/health":
                with lock:
                    health = {
                        "shards": ring.shards(),
                        "tables": len(tables),
                        "replicas": {
                            shard_id: len(replicas)
                            for shard_id, replicas in shards.items()
                        },
                        "quorum": {
                            "N": N,
                            "W": W,
                            "R": R,
                        },
                    }

                health["write_gate"] = write_gate.status()

                return self.reply_json(
                    200, health, head
                )

            if len(parts) == 3 and parts[1] == "tables":
                table = unquote(parts[2])

                if self.command == "PUT":
                    return self._create_table(table, head)

            if (
                len(parts) == 5
                and parts[1] == "tables"
                and parts[3] == "items"
            ):
                table = unquote(parts[2])
                key = unquote(parts[4])

                body = (
                    self.read_body()
                    if self.command == "PUT"
                    else None
                )

                return self._item_request(
                    table,
                    key,
                    body,
                    head,
                )

            return self.reply_json(
                404, {"error": "not found"}, head
            )

        def do_GET(self):
            if self.path == "/shards":
                with lock:
                    return self.reply_json(
                        200, {"shards": shards}
                    )

            self._route()

        def do_HEAD(self):
            self._route(head=True)

        def do_PUT(self):
            self._route()

        def do_DELETE(self):
            self._route()

        def do_POST(self):
            if self.path != "/shards":
                return self.reply_json(
                    404, {"error": "not found"}
                )

            try:
                info = json.loads(self.read_body() or b"{}")

                shard_id = str(info["id"])
                replica_id = str(info["replica_id"])
                role = str(info["role"])
                url = str(info["url"]).rstrip("/")
                activate = info.get("activate", True)

                if not isinstance(activate, bool):
                    raise ValueError("activate must be a boolean")

                if role not in ("leader", "follower"):
                    raise ValueError("Invalid replica role")

                if not shard_id or not replica_id or not url:
                    raise ValueError("Empty registration field")

            except (ValueError, KeyError, TypeError):
                return self.reply_json(
                    400,
                    {
                        "error": (
                            "expected JSON with id, "
                            "replica_id, role and url"
                        )
                    },
                )

            with lock:
                replicas = shards.setdefault(shard_id, {})

                if replica_id not in replicas and len(replicas) >= N:
                    return self.reply_json(
                        409,
                        {"error": "replica set is full"},
                    )

                for existing_id, replica in replicas.items():
                    if existing_id == replica_id:
                        continue

                    if replica["url"] == url:
                        return self.reply_json(
                            409,
                            {"error": "replica URL already registered"},
                        )

                    if role == "leader" and replica["role"] == "leader":
                        return self.reply_json(
                            409,
                            {"error": "leader already registered"},
                        )

                replicas[replica_id] = {
                    "url": url,
                    "role": role,
                }

                if activate:
                    ring.add(shard_id)

            return self.reply_json(
                201,
                {
                    "id": shard_id,
                    "replica_id": replica_id,
                    "role": role,
                    "url": url,
                },
            )

    CoordinatorHandler.write_gate = write_gate

    return CoordinatorHandler


def serve(port=PORT):
    ring = Ring()
    shards = {}
    tables = set()
    lock = threading.Lock()
    write_gate = WriteGate()

    handler = make_handler(
        ring,
        shards,
        tables,
        lock,
        write_gate=write_gate,
    )

    server = ThreadingHTTPServer(
        ("0.0.0.0", port),
        handler,
    )

    handler.metrics.start_server()

    server.serve_forever()
