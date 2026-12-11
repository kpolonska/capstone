"""Two-stage record migration between logical shards."""

import json
import time
import urllib.request

from concurrent.futures import ThreadPoolExecutor


MIGRATION_TIMEOUT = 60
REPLICA_COUNT = 3


class MigrationError(RuntimeError):
    pass


class Migration:
    def __init__(self, active_ring, candidate_ring, shards):
        self.active_ring = active_ring.copy()
        self.candidate_ring = candidate_ring.copy()

        self.shards = {
            shard_id: {
                replica_id: dict(replica)
                for replica_id, replica in replicas.items()
            }
            for shard_id, replicas in shards.items()
        }

        self.moved_records = 0
        self.synchronized_events = 0
        self.imported_versions = {}
        self.expected_records = {}
        self.snapshot_sequences = {}
        self.final_sequences = {}
        self.copy_complete = False

        self._validate()

    def _validate(self):
        active = set(self.active_ring.shards())
        candidate = set(self.candidate_ring.shards())

        if not active or not candidate:
            raise MigrationError("Ring cannot be empty")

        if active == candidate:
            raise MigrationError("Ring ownership has not changed")

        for shard_id in active | candidate:
            replicas = self.shards.get(shard_id, {})

            if len(replicas) != REPLICA_COUNT:
                raise MigrationError(
                    f"Shard {shard_id} requires three replicas"
                )

            self._leader(shard_id)

    def _leader(self, shard_id):
        leaders = [
            replica
            for replica in self.shards[shard_id].values()
            if replica["role"] == "leader"
        ]

        if len(leaders) != 1:
            raise MigrationError(
                f"Shard {shard_id} requires exactly one leader"
            )

        return leaders[0]

    def _request(self, url, path, method="GET", payload=None):
        body = (
            json.dumps(payload).encode("utf-8")
            if payload is not None
            else None
        )

        request = urllib.request.Request(
            url.rstrip("/") + path,
            data=body,
            method=method,
            headers={"Content-Type": "application/json"},
        )

        try:
            with urllib.request.urlopen(
                request,
                timeout=MIGRATION_TIMEOUT,
            ) as response:
                return json.load(response)

        except (OSError, ValueError) as exc:
            raise MigrationError(
                f"{method} {url}{path} failed: {exc}"
            ) from exc

    def _snapshot(self, replica):
        return self._request(
            replica["url"],
            "/migration/snapshot",
        )

    def _events(self, replica, after):
        return self._request(
            replica["url"],
            f"/migration/events?after={after}",
        )

    def _destination(self, source_id, record):
        key = record["key"].encode("utf-8")

        current_owner = self.active_ring.lookup(key)
        future_owner = self.candidate_ring.lookup(key)

        if current_owner != source_id:
            return None

        if current_owner == future_owner:
            return None

        return future_owner

    def _import(self, shard_id, record):
        leader = self._leader(shard_id)

        result = self._request(
            leader["url"],
            "/migration/import",
            method="POST",
            payload=record,
        )

        version = result["version"]

        self.imported_versions[shard_id] = max(
            self.imported_versions.get(shard_id, 0),
            version,
        )

        self.expected_records.setdefault(
            shard_id, {}
        )[record["key"]] = dict(record)

    def copy_records(self):
        """Stage one: copy records while writes remain enabled."""
        if self.copy_complete:
            raise MigrationError("Initial copy already completed")

        moved = 0

        # Capture all source snapshots before importing anything.
        snapshots = {}

        for source_id in self.active_ring.shards():
            source = self._leader(source_id)
            snapshot = self._snapshot(source)

            snapshots[source_id] = snapshot
            self.snapshot_sequences[source_id] = (
                snapshot["last_applied"]
            )

        for source_id, snapshot in snapshots.items():
            for record in snapshot["records"]:
                destination = self._destination(
                    source_id, record
                )

                if destination is None:
                    continue

                self._import(destination, record)
                moved += 1

        self.moved_records = moved
        self.copy_complete = True

        return moved

    def final_sync(self):
        """
        Stage two: transfer modifications since the initial copy.

        The caller must freeze writes and drain in-flight writes
        before invoking this method.
        """
        if not self.copy_complete:
            raise MigrationError("Initial copy is incomplete")

        self.final_sequences = {}
        pending = []

        for source_id, after in self.snapshot_sequences.items():
            source = self._leader(source_id)
            result = self._events(source, after)

            final_sequence = result["last_applied"]
            events = result["events"]

            if result["after"] != after:
                raise MigrationError(
                    "Unexpected starting sequence"
                )

            if final_sequence < after:
                raise MigrationError(
                    "Source sequence moved backwards"
                )

            expected = after + 1

            for event in events:
                if event["version"] != expected:
                    raise MigrationError(
                        f"Missing event {expected} "
                        f"on shard {source_id}"
                    )

                expected += 1

                destination = self._destination(
                    source_id, event
                )

                if destination is not None:
                    pending.append((destination, event))

            if expected != final_sequence + 1:
                raise MigrationError(
                    f"Incomplete events from shard {source_id}"
                )

            self.final_sequences[source_id] = final_sequence

        # Fetch and validate all source events before importing.
        # Keep the latest modification for each migrating key.
        latest = {}

        for destination, event in pending:
            latest[(destination, event["key"])] = event

        for (destination, key), event in latest.items():
            self._import(destination, event)

        self.synchronized_events = len(pending)

        return self.synchronized_events

    @staticmethod
    def _same_record(expected, actual):
        return (
            expected["key"] == actual["key"]
            and expected["op"] == actual["op"]
            and expected["timestamp"] == actual["timestamp"]
            and expected.get("value") == actual.get("value")
        )

    def _verify_replica(self, replica, expected, version):
        snapshot = self._snapshot(replica)

        if snapshot["last_applied"] < version:
            return False

        records = {
            record["key"]: record
            for record in snapshot["records"]
        }

        for key, expected_record in expected.items():
            actual = records.get(key)

            if actual is None:
                return False

            if not self._same_record(expected_record, actual):
                return False

        return True

    def verify(self, timeout=60, interval=0.5):
        deadline = time.monotonic() + timeout

        while True:
            jobs = []

            for shard_id, expected in self.expected_records.items():
                version = self.imported_versions[shard_id]

                for replica in self.shards[shard_id].values():
                    jobs.append((replica, expected, version))

            if not jobs:
                return True

            try:
                with ThreadPoolExecutor(
                    max_workers=len(jobs)
                ) as executor:
                    futures = [
                        executor.submit(
                            self._verify_replica,
                            replica,
                            expected,
                            version,
                        )
                        for replica, expected, version in jobs
                    ]

                    verified = all(
                        future.result()
                        for future in futures
                    )

                if verified:
                    return True

            except MigrationError:
                pass

            remaining = deadline - time.monotonic()

            if remaining <= 0:
                raise MigrationError(
                    "Destination replicas did not synchronize"
                )

            time.sleep(min(interval, remaining))

    def run(self):
        """
        Perform the initial copying stage only.

        Final synchronization and ring activation must be
        controlled separately by the coordinator.
        """
        moved = self.copy_records()
        self.verify()

        return {
            "moved_records": moved,
            "active_shards": self.active_ring.shards(),
            "candidate_shards": self.candidate_ring.shards(),
            "snapshot_sequences": dict(self.snapshot_sequences),
            "verified": True,
        }
