
"""Shard server: stores items in memory with S3-backed replication."""

import base64
import json
import logging
import os
import threading
import time

from http.server import ThreadingHTTPServer
from urllib.parse import unquote, urlsplit, parse_qs

from .common import Base
from .metrics import Metrics
from .event_log import S3EventLog
from .metadata import MetadataStore
from .write_fence import WriteFence, WriteFenceError

PORT = 8081


class ShardState:
    def __init__(self, event_log=None, is_leader=True,
                 local_path=None, fence_store=None):
        self.items = {}
        self.versions = {}
        self.timestamps = {}
        self.last_timestamp = 0
        self.last_applied = 0
        self.lock = threading.RLock()

        self.event_log = event_log
        self.is_leader = is_leader
        self.local_path = local_path
        self.write_failed = False
        self.write_fence = WriteFence(store=fence_store)

        self.metrics = Metrics()
        self.update_metrics()

    def update_metrics(self):
        self.metrics.update_replica(
            records=len(self.items),
            last_applied=self.last_applied,
            ready=not self.write_failed,
        )

    def fence_status(self):
        with self.lock:
            return self.write_fence.status()

    def establish_barrier(self, migration_id, expected_epoch):
        if not self.is_leader:
            raise PermissionError(
                "Only the leader accepts barriers"
            )

        with self.lock:
            if self.write_failed:
                raise RuntimeError("Leader requires recovery")

            self.write_fence.establish(
                migration_id,
                expected_epoch,
            )

            return self.write_fence.status()

    def release_barrier(self, migration_id, epoch):
        if not self.is_leader:
            raise PermissionError(
                "Only the leader releases barriers"
            )

        with self.lock:
            self.write_fence.release(
                migration_id,
                epoch,
            )

            return self.write_fence.status()

    def apply_event(self, event):
        version = event["version"]
        timestamp = event.get("timestamp", 0)
        key = event["key"]
        op = event["op"]

        if version != self.last_applied + 1:
            raise RuntimeError("Unexpected event sequence")

        if op not in ("PUT", "DELETE"):
            raise ValueError("Unknown operation")

        if type(timestamp) is not int or timestamp < 0:
            raise ValueError("Invalid record timestamp")

        incoming = (timestamp, version)

        current = (
            self.timestamps.get(key, 0),
            self.versions.get(key, 0),
        )

        if incoming > current:
            if op == "PUT":
                self.items[key] = event["value"]
            else:
                self.items.pop(key, None)

            self.timestamps[key] = timestamp
            self.versions[key] = version

        self.last_timestamp = max(
            self.last_timestamp, timestamp
        )

        self.last_applied = version
        self.update_metrics()

    def persist_event(self, event):
        if self.local_path is None:
            return

        record = dict(event)

        if "value" in record:
            record["value"] = base64.b64encode(
                record["value"]
            ).decode("ascii")

        with open(self.local_path, "a", encoding="utf-8") as f:
            f.write(json.dumps(record) + "\n")
            f.flush()
            os.fsync(f.fileno())

    def restore(self):
        with self.lock:
            self.write_failed = True
            self.update_metrics()

            self.items.clear()
            self.versions.clear()
            self.timestamps.clear()
            self.last_timestamp = 0
            self.last_applied = 0
            self.update_metrics()

            if self.local_path and os.path.exists(self.local_path):
                with open(self.local_path, "rb+") as f:
                    while True:
                        position = f.tell()
                        line = f.readline()

                        if not line:
                            break

                        if not line.endswith(b"\n"):
                            f.seek(position)
                            f.truncate()
                            break

                        event = json.loads(line)

                        if "value" in event:
                            event["value"] = base64.b64decode(
                                event["value"]
                            )

                        self.apply_event(event)

            self.synchronize()
            self.write_failed = False
            self.update_metrics()

    def observe_pending_event(self, timestamp):
        if timestamp is None:
            self.metrics.lag_known.set(0)
            return

        self.metrics.pending_since.set(timestamp)
        self.metrics.lag_known.set(1)

    def synchronize(self):
        if self.event_log is None:
            return

        with self.lock:
            try:
                if isinstance(self.event_log, S3EventLog):
                    events = self.event_log.read_after(
                        self.last_applied,
                        on_pending=self.observe_pending_event,
                    )
                else:
                    events = self.event_log.read_after(
                        self.last_applied
                    )

                for event in events:
                    self.persist_event(event)
                    self.apply_event(event)

                self.metrics.pending_since.set(0)
                self.metrics.lag_known.set(1)
                self.metrics.last_sync_timestamp.set(time.time())

            except Exception:
                self.write_failed = True
                self.metrics.replication_errors.inc()
                self.metrics.lag_known.set(0)
                self.update_metrics()
                raise

    def snapshot(self):
        """Return a consistent snapshot of records and tombstones."""
        with self.lock:
            if self.write_failed:
                raise RuntimeError("Replica requires recovery")

            records = []

            for key, version in self.versions.items():
                record = {
                    "key": key,
                    "version": version,
                    "timestamp": self.timestamps.get(key, 0),
                    "op": "PUT" if key in self.items else "DELETE",
                }

                if key in self.items:
                    record["value"] = self.items[key]

                records.append(record)

            return {
                "last_applied": self.last_applied,
                "records": records,
            }

    def migration_events(self, after):
        """Return committed events generated after a snapshot."""
        if not self.is_leader:
            raise PermissionError(
                "Only the leader provides migration events"
            )

        if type(after) is not int or after < 0:
            raise ValueError("Invalid starting sequence")

        with self.lock:
            if self.write_failed:
                raise RuntimeError("Leader requires recovery")

            final_sequence = self.last_applied

            if after > final_sequence:
                raise ValueError(
                    "Starting sequence exceeds committed sequence"
                )

        if after == final_sequence:
            return {
                "after": after,
                "last_applied": final_sequence,
                "events": [],
            }

        if self.event_log is None:
            raise RuntimeError("Event log is unavailable")

        events = []
        expected = after + 1

        for event in self.event_log.read_after(after):
            if event["version"] != expected:
                raise RuntimeError(
                    f"Expected event {expected}, "
                    f"got {event['version']}"
                )

            events.append(dict(event))
            expected += 1

            if expected > final_sequence:
                break

        if expected != final_sequence + 1:
            raise RuntimeError(
                "Incomplete migration event sequence"
            )

        with self.lock:
            if self.write_failed:
                raise RuntimeError("Leader requires recovery")

            if self.last_applied != final_sequence:
                raise RuntimeError(
                    "Source changed during final synchronization"
                )

        return {
            "after": after,
            "last_applied": final_sequence,
            "events": events,
        }

    def import_record(self, record):
        """Persist a migrated record using a destination-local sequence."""
        if not self.is_leader:
            raise PermissionError("Only the leader accepts imports")

        key = record["key"]
        op = record["op"]
        timestamp = record["timestamp"]
        value = record.get("value")

        if not isinstance(key, str) or not key:
            raise ValueError("Invalid record key")

        if op not in ("PUT", "DELETE"):
            raise ValueError("Unknown operation")

        if type(timestamp) is not int or timestamp < 0:
            raise ValueError("Invalid record timestamp")

        if op == "PUT" and not isinstance(value, bytes):
            raise ValueError("PUT requires bytes")

        if op == "DELETE" and value is not None:
            raise ValueError("DELETE must not contain a value")

        with self.lock:
            if self.write_failed:
                raise RuntimeError("Leader requires recovery")

            if key in self.versions:
                current_timestamp = self.timestamps[key]

                if timestamp < current_timestamp:
                    raise ValueError(
                        "Destination has a newer record"
                    )

                if timestamp == current_timestamp:
                    same = (
                        key in self.items and self.items[key] == value
                        if op == "PUT"
                        else key not in self.items
                    )

                    if not same:
                        raise ValueError(
                            "Conflicting records with equal timestamps"
                        )

                    return self.versions[key]

            version = self.last_applied + 1

            event = {
                "version": version,
                "timestamp": timestamp,
                "op": op,
                "key": key,
            }

            if op == "PUT":
                event["value"] = value

            try:
                if self.event_log is not None:
                    self.event_log.append(
                        version,
                        op,
                        key,
                        value,
                        timestamp=timestamp,
                    )

                self.persist_event(event)
                self.apply_event(event)

            except Exception:
                self.write_failed = True
                self.update_metrics()
                raise

            return version

    def write(self, op, key, value=None, epoch=1):
        if not self.is_leader:
            raise PermissionError("Only the leader accepts writes")

        with self.lock:
            if self.write_failed:
                raise RuntimeError("Leader requires recovery")

            # Validate permissions under the same lock
            # used to persist and apply the write.
            self.write_fence.validate(epoch)

            if op not in ("PUT", "DELETE"):
                raise ValueError("Unknown operation")

            if op == "DELETE" and key not in self.items:
                return None

            version = self.last_applied + 1
            timestamp = max(
                time.time_ns(), self.last_timestamp + 1
            )

            event = {
                "version": version,
                "timestamp": timestamp,
                "op": op,
                "key": key,
            }

            if op == "PUT":
                event["value"] = value

            try:
                if self.event_log is not None:
                    self.event_log.append(
                        version, op, key, value,
                        timestamp=timestamp,
                    )

                self.persist_event(event)
                self.apply_event(event)

            except Exception:
                self.write_failed = True
                self.update_metrics()
                raise

            return version


def make_handler(state):
    class ShardHandler(Base):
        metrics = state.metrics
        node_type = "shard-leader" if state.is_leader else "shard-follower"

        def _key(self):
            if not self.path.startswith("/data/"):
                return None

            return unquote(self.path[len("/data/"):])

        def _route(self, head=False):
            if self.path == "/health":
                with state.lock:
                    return self.reply_json(
                        503 if state.write_failed else 200,
                        {
                            "build_version": os.environ.get(
                                "BUILD_VERSION", "development"
                            ),
                            "items": len(state.items),
                            "last_applied": state.last_applied,
                            "is_leader": state.is_leader,
                            "write_failed": state.write_failed,
                            "write_fence": state.write_fence.status(),
                        },
                        head,
                    )

            key = self._key()

            if key is None:
                return self.reply_json(
                    404, {"error": "not found"}, head
                )

            if self.command in ("PUT", "DELETE"):
                body = (
                    self.read_body()
                    if self.command == "PUT"
                    else None
                )

                if not state.is_leader:
                    return self.reply_json(
                        403,
                        {"error": "Only the leader accepts writes"},
                        head,
                    )

                # Temporary compatibility with the existing
                # coordinator. Missing epochs mean epoch 1,
                # never the shard's current epoch.
                try:
                    epoch = int(
                        self.headers.get("X-Write-Epoch", "1")
                    )
                except (ValueError, TypeError):
                    return self.reply_json(
                        400,
                        {"error": "Invalid write epoch"},
                        head,
                    )

                try:
                    with state.lock:
                        version = state.write(
                            self.command,
                            key,
                            body,
                            epoch=epoch,
                        )
                        timestamp = state.timestamps.get(key, 0)

                except WriteFenceError as exc:
                    return self.reply_json(
                        409,
                        {
                            "error": str(exc),
                            "code": "WRITE_FENCED",
                        },
                        head,
                    )

                except Exception:
                    logging.exception("Shard write failed")

                    return self.reply_json(
                        503,
                        {"error": "Write failed"},
                        head,
                    )

                if version is None:
                    return self.reply_json(
                        404, {"error": "no such item"}, head
                    )

                return self.reply(
                    200,
                    b"",
                    head=head,
                    headers={
                        "X-Version": version,
                        "X-Record-Timestamp": timestamp,
                    },
                )

            with state.lock:
                if state.write_failed:
                    return self.reply_json(
                        503,
                        {"error": "Replica requires recovery"},
                        head,
                    )

                value = state.items.get(key)
                version = state.versions.get(key, 0)
                timestamp = state.timestamps.get(key, 0)

            headers = {
                "X-Version": version,
                "X-Record-Timestamp": timestamp,
            }

            if value is None:
                return self.reply_json(
                    404,
                    {"error": "no such item"},
                    head,
                    headers=headers,
                )

            return self.reply(
                200,
                value,
                head=head,
                headers=headers,
            )

        def do_GET(self):
            if self.path == "/migration/fence":
                return self.reply_json(
                    200,
                    state.fence_status(),
                )

            if self.path == "/migration/snapshot":
                try:
                    snapshot = state.snapshot()

                except RuntimeError:
                    return self.reply_json(
                        503,
                        {"error": "Replica requires recovery"},
                    )

                for record in snapshot["records"]:
                    if "value" in record:
                        record["value"] = base64.b64encode(
                            record["value"]
                        ).decode("ascii")

                return self.reply_json(200, snapshot)

            parsed = urlsplit(self.path)

            if parsed.path == "/migration/events":
                if not state.is_leader:
                    return self.reply_json(
                        403,
                        {"error": "Only the leader provides events"},
                    )

                try:
                    params = parse_qs(parsed.query)
                    values = params.get("after", [])

                    if len(values) != 1:
                        raise ValueError(
                            "Expected one after parameter"
                        )

                    after = int(values[0])
                    result = state.migration_events(after)

                    for event in result["events"]:
                        if "value" in event:
                            event["value"] = base64.b64encode(
                                event["value"]
                            ).decode("ascii")

                    return self.reply_json(200, result)

                except ValueError as exc:
                    return self.reply_json(
                        400, {"error": str(exc)}
                    )

                except Exception:
                    logging.exception(
                        "Migration event retrieval failed"
                    )

                    return self.reply_json(
                        503,
                        {"error": "Migration events unavailable"},
                    )

            self._route()

        def _handle_barrier(self):
            if not state.is_leader:
                return self.reply_json(
                    403,
                    {"error": "Only the leader manages barriers"},
                )

            try:
                payload = json.loads(self.read_body())

                if not isinstance(payload, dict):
                    raise ValueError("Expected an object")

                migration_id = payload["migration_id"]

                if self.path == "/migration/fence/establish":
                    result = state.establish_barrier(
                        migration_id,
                        payload["expected_epoch"],
                    )
                else:
                    result = state.release_barrier(
                        migration_id,
                        payload["epoch"],
                    )

                return self.reply_json(200, result)

            except WriteFenceError as exc:
                return self.reply_json(
                    409,
                    {"error": str(exc)},
                )

            except (ValueError, KeyError, TypeError) as exc:
                return self.reply_json(
                    400,
                    {"error": str(exc)},
                )

            except Exception:
                logging.exception("Barrier operation failed")

                return self.reply_json(
                    503,
                    {"error": "Barrier operation failed"},
                )

        def do_POST(self):
            if self.path in (
                "/migration/fence/establish",
                "/migration/fence/release",
            ):
                return self._handle_barrier()

            if self.path != "/migration/import":
                return self.reply_json(
                    404, {"error": "not found"}
                )

            if not state.is_leader:
                return self.reply_json(
                    403,
                    {"error": "Only the leader accepts imports"},
                )

            try:
                record = json.loads(self.read_body())

                if not isinstance(record, dict):
                    raise ValueError("Expected a record object")

                if "value" in record:
                    record["value"] = base64.b64decode(
                        record["value"],
                        validate=True,
                    )

                version = state.import_record(record)

            except (ValueError, KeyError, TypeError) as exc:
                return self.reply_json(
                    400, {"error": str(exc)}
                )

            except Exception:
                logging.exception("Migration import failed")

                return self.reply_json(
                    503,
                    {"error": "Migration import failed"},
                )

            return self.reply_json(
                200, {"version": version}
            )

        def do_HEAD(self):
            self._route(head=True)

        def do_PUT(self):
            self._route()

        def do_DELETE(self):
            self._route()

    return ShardHandler


def replication_loop(state, interval=0.5):
    while True:
        try:
            if state.write_failed:
                state.restore()
            elif not state.is_leader:
                state.synchronize()

        except Exception:
            logging.exception(
                "Replica synchronization or recovery failed"
            )

        time.sleep(interval)


def serve(port=PORT):
    import boto3

    shard_id = os.environ["SHARD_ID"]
    bucket = os.environ["REPLICATION_BUCKET"]
    replica_role = os.environ["REPLICA_ROLE"]

    if replica_role not in ("leader", "follower"):
        raise ValueError("Invalid replica role")

    local_path = "/var/lib/kv/events.jsonl"

    os.makedirs(
        os.path.dirname(local_path),
        exist_ok=True,
    )

    client = boto3.client("s3")

    event_log = S3EventLog(
        client=client,
        bucket=bucket,
        shard_id=shard_id,
    )

    fence_store = (
        MetadataStore(
            client=client,
            bucket=bucket,
            name=f"fence-{shard_id}",
        )
        if replica_role == "leader"
        else None
    )

    state = ShardState(
        event_log=event_log,
        is_leader=(replica_role == "leader"),
        local_path=local_path,
        fence_store=fence_store,
    )

    state.restore()

    threading.Thread(
        target=replication_loop,
        args=(state,),
        daemon=True,
    ).start()

    server = ThreadingHTTPServer(
        ("0.0.0.0", port),
        make_handler(state),
    )

    state.metrics.start_server()

    server.serve_forever()
