"""Coordinator: public REST API on port 8080 with quorum reads."""

import json
import os
import threading
import urllib.error
import urllib.request

from concurrent.futures import ThreadPoolExecutor
from http.server import ThreadingHTTPServer
from urllib.parse import quote, unquote

from .common import Base
from .metrics import Metrics
from .ring import Ring
from .migration import MigrationError
from .migration_controller import MigrationController
from .write_gate import WriteGate
from .metadata import MetadataStore
from .cluster_state import ClusterState

PORT = 8080
MANAGEMENT_PORT = 8082
SHARD_TIMEOUT = 3

N = 3
W = 1
R = 3


def make_handler(
    ring,
    shards,
    tables,
    lock,
    write_gate=None,
    write_epochs=None,
    cluster_state=None,
):
    registry = Metrics()

    if write_gate is None:
        write_gate = WriteGate()

    if write_epochs is None:
        write_epochs = {}

    with lock:
        for shard_id in shards:
            write_epochs.setdefault(shard_id, 1)

    migration_controller = MigrationController(
        ring=ring,
        shards=shards,
        lock=lock,
        write_gate=write_gate,
        write_epochs=write_epochs,
        cluster_state=cluster_state,
        tables=tables,
    )

    class CoordinatorHandler(Base):
        metrics = registry
        node_type = "coordinator"

        def _forward(
            self,
            shard_url,
            pkey,
            method,
            body=None,
            epoch=None,
        ):
            headers = {
                "X-Trace-ID": self.trace_id,
            }

            if method in ("PUT", "DELETE"):
                if type(epoch) is not int or epoch < 1:
                    return 503, b"", None, None

                headers["X-Write-Epoch"] = str(epoch)

            req = urllib.request.Request(
                f"{shard_url}/data/{quote(pkey, safe='')}",
                data=body,
                method=method,
                headers=headers,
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

        def _write(self, replicas, pkey, method, body, epoch):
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
                epoch=epoch,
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
                    if cluster_state is not None:
                        if cluster_state.recovery_required:
                            return self._write_unavailable(head)

                        if table not in tables:
                            try:
                                cluster_state.save(
                                    ring.shards(),
                                    tables | {table},
                                    write_epochs,
                                    cluster_state.data["migration_pending"],
                                )
                            except Exception:
                                return self._write_unavailable(head)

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
                epoch = None

                # Capture ownership, replica addresses and
                # write epoch under the same coordinator lock.
                #
                # A forwarded request must retain this epoch
                # even if migration changes the ring later.
                with lock:
                    if is_write and cluster_state is not None:
                        if cluster_state.recovery_required:
                            return self._write_unavailable(head)

                    exists = table in tables

                    if exists:
                        try:
                            shard_id = ring.lookup(pkey.encode())

                            replicas = [
                                dict(replica)
                                for replica in shards.get(shard_id, {}).values()
                            ]

                            if is_write:
                                epoch = write_epochs.get(shard_id)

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
                    if type(epoch) is not int or epoch < 1:
                        return self.reply_json(
                            503,
                            {
                                "error": (
                                    f"Shard {shard_id}: "
                                    "write epoch unavailable"
                                )
                            },
                            head,
                        )

                    status, data, version, timestamp = self._write(
                        replicas,
                        pkey,
                        method,
                        body,
                        epoch,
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

            if is_write and status == 409:
                return self.reply_json(
                    503,
                    {
                        "error": (
                            f"Shard {shard_id}: "
                            "write rejected by fencing"
                        ),
                        "code": "WRITE_FENCED",
                    },
                    head,
                    headers={"Retry-After": "1"},
                )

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
                        "write_epochs": dict(write_epochs),
                    }

                health["metadata_recovery_required"] = (
                    cluster_state.recovery_required
                    if cluster_state is not None
                    else False
                )

                health["write_gate"] = write_gate.status()
                health["migration"] = migration_controller.status()
                health["build_version"] = os.environ.get(
                    "BUILD_VERSION", "development"
                )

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

        def _migration_request(self):
            try:
                payload = json.loads(self.read_body())
                target = payload["shards"]

                if target not in (["a"], ["a", "b"]):
                    raise ValueError("Unsupported target topology")

                with lock:
                    candidate = ring.copy()

                    for shard_id in target:
                        if len(shards.get(shard_id, {})) != N:
                            raise ValueError(
                                f"Shard {shard_id} is not fully registered"
                            )

                    for shard_id in candidate.shards():
                        if shard_id not in target:
                            candidate.remove(shard_id)

                    for shard_id in target:
                        candidate.add(shard_id)

                result = migration_controller.run(candidate)

                return self.reply_json(
                    200 if result["state"] == "completed" else 503,
                    result,
                )

            except MigrationError as exc:
                return self.reply_json(
                    409, {"error": str(exc)}
                )

            except (ValueError, KeyError, TypeError) as exc:
                return self.reply_json(
                    400, {"error": str(exc)}
                )

        def do_POST(self):
            if self.path == "/migration":
                return self._migration_request()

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

            leader_fence = None

            if cluster_state is not None and role == "leader":
                try:
                    with urllib.request.urlopen(
                        f"{url}/migration/fence",
                        timeout=SHARD_TIMEOUT,
                    ) as response:
                        leader_fence = json.load(response)

                    if (
                        type(leader_fence["epoch"]) is not int
                        or leader_fence["epoch"] < 1
                        or leader_fence["fenced"]
                    ):
                        raise ValueError("Leader fence unavailable")

                except Exception:
                    return self.reply_json(
                        503,
                        {"error": "Leader fence verification failed"},
                    )

            with lock:
                if cluster_state is not None:
                    if shard_id not in ("a", "b"):
                        return self.reply_json(
                            400, {"error": "Unknown shard"}
                        )

                    if migration_controller.operation_lock.locked():
                        return self.reply_json(
                            409, {"error": "Migration in progress"}
                        )

                if leader_fence is not None:
                    expected_epoch = write_epochs.get(shard_id, 1)

                    if leader_fence["epoch"] != expected_epoch:
                        return self.reply_json(
                            409,
                            {
                                "error": "Leader epoch mismatch",
                                "expected": expected_epoch,
                                "actual": leader_fence["epoch"],
                            },
                        )

                replicas = dict(shards.get(shard_id, {}))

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

                updated_epochs = dict(write_epochs)
                updated_epochs.setdefault(shard_id, 1)

                if cluster_state is not None:
                    if cluster_state.recovery_required:
                        return self.reply_json(
                            503,
                            {"error": "Cluster metadata requires recovery"},
                        )

                    updated_shards = dict(shards)
                    updated_shards[shard_id] = replicas

                    try:
                        cluster_state.save(
                            ring.shards(),
                            tables,
                            updated_epochs,
                            cluster_state.data["migration_pending"],
                            replicas=updated_shards,
                        )
                    except Exception:
                        return self.reply_json(
                            503,
                            {"error": "Replica persistence failed"},
                        )

                shards[shard_id] = replicas
                write_epochs.update(updated_epochs)

                if activate and cluster_state is None:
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

    CoordinatorHandler.migration_controller = migration_controller
    CoordinatorHandler.write_gate = write_gate
    CoordinatorHandler.write_epochs = write_epochs

    return CoordinatorHandler


def separate_handlers(handler):
    class PublicHandler(handler):
        def do_GET(self):
            self._route()

        def do_POST(self):
            self.close_connection = True
            return self.reply_json(
                404, {"error": "not found"}
            )

    class ManagementHandler(handler):
        def do_GET(self):
            if self.path in ("/health", "/shards"):
                return super().do_GET()

            return self.reply_json(
                404, {"error": "not found"}
            )

        def do_POST(self):
            if self.path in ("/shards", "/migration"):
                return super().do_POST()

            self.close_connection = True
            return self.reply_json(
                404, {"error": "not found"}
            )

        def do_HEAD(self):
            return self.reply_json(
                405, {"error": "method not allowed"},
                True,
            )

        def do_PUT(self):
            self.close_connection = True
            return self.reply_json(
                405, {"error": "method not allowed"}
            )

        def do_DELETE(self):
            self.close_connection = True
            return self.reply_json(
                405, {"error": "method not allowed"}
            )

    return PublicHandler, ManagementHandler


def serve(port=PORT, management_port=MANAGEMENT_PORT):
    ring = Ring()
    shards = {}
    tables = set()
    lock = threading.Lock()
    write_gate = WriteGate()
    write_epochs = {}

    import boto3

    bucket = os.environ["REPLICATION_BUCKET"]

    initial_shards = (
        ["a", "b"]
        if os.environ.get("ENABLE_SHARD_B", "true") == "true"
        else ["a"]
    )

    cluster_state = ClusterState(
        MetadataStore(
            boto3.client("s3"),
            bucket,
            "coordinator",
        ),
        initial_shards,
    )

    for shard_id in cluster_state.data["active_shards"]:
        ring.add(shard_id)

    tables.update(cluster_state.data["tables"])
    write_epochs.update(cluster_state.data["write_epochs"])

    shards.update({
        shard_id: {
            replica_id: dict(replica)
            for replica_id, replica in replicas.items()
        }
        for shard_id, replicas in
        cluster_state.data["replicas"].items()
    })

    handler = make_handler(
        ring,
        shards,
        tables,
        lock,
        write_gate=write_gate,
        write_epochs=write_epochs,
        cluster_state=cluster_state,
    )

    public_handler, management_handler = separate_handlers(
        handler
    )

    public_server = ThreadingHTTPServer(
        ("0.0.0.0", port),
        public_handler,
    )

    management_server = ThreadingHTTPServer(
        ("0.0.0.0", management_port),
        management_handler,
    )

    handler.metrics.start_server()

    management_thread = threading.Thread(
        target=management_server.serve_forever,
        daemon=True,
    )

    management_thread.start()

    try:
        public_server.serve_forever()
    finally:
        management_server.shutdown()
        management_server.server_close()
        public_server.server_close()
