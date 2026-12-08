
import threading
import unittest

from http.server import ThreadingHTTPServer

from kvapp.migration import Migration, MigrationError
from kvapp.ring import Ring
from kvapp.shard import ShardState, make_handler


class MemoryEventLog:
    def __init__(self):
        self.events = []
        self.lock = threading.Lock()

    def append(self, version, op, key, value=None, timestamp=0):
        event = {
            "version": version,
            "op": op,
            "key": key,
            "timestamp": timestamp,
        }

        if value is not None:
            event["value"] = value

        with self.lock:
            self.events.append(event)

    def read_after(self, version):
        with self.lock:
            return [
                dict(event)
                for event in self.events
                if event["version"] > version
            ]


class TestMigration(unittest.TestCase):
    def setUp(self):
        self.servers = []
        self.shards = {}
        self.states = {}

        for shard_id in ("a", "b"):
            log = MemoryEventLog()

            self.shards[shard_id] = {}
            self.states[shard_id] = []

            for index in range(3):
                is_leader = index == 0

                state = ShardState(
                    event_log=log,
                    is_leader=is_leader,
                )

                server = ThreadingHTTPServer(
                    ("127.0.0.1", 0),
                    make_handler(state),
                )

                threading.Thread(
                    target=server.serve_forever,
                    daemon=True,
                ).start()

                self.servers.append(server)
                self.states[shard_id].append(state)

                self.shards[shard_id][str(index)] = {
                    "role": (
                        "leader" if is_leader else "follower"
                    ),
                    "url": (
                        f"http://127.0.0.1:{server.server_port}"
                    ),
                }

        self.active = Ring()
        self.active.add("a")

        self.candidate = self.active.copy()
        self.candidate.add("b")

    def tearDown(self):
        for server in self.servers:
            server.shutdown()
            server.server_close()

    def synchronize(self, shard_id):
        for state in self.states[shard_id][1:]:
            state.synchronize()

    def make_migration(self):
        return Migration(
            self.active,
            self.candidate,
            self.shards,
        )

    def keys_for(self, shard_id, count=1):
        keys = []

        for index in range(10000):
            key = f"test/key{index}"

            if self.candidate.lookup(key.encode()) == shard_id:
                keys.append(key)

                if len(keys) == count:
                    return keys

        raise RuntimeError("Could not find matching keys")

    def test_migrate_only_changed_ownership(self):
        source = self.states["a"][0]
        destination = self.states["b"][0]

        for index in range(100):
            key = f"test/key{index}"
            source.write("PUT", key, key.encode())

        expected = {
            key: value
            for key, value in source.items.items()
            if self.candidate.lookup(key.encode()) == "b"
        }

        migration = self.make_migration()

        moved = migration.copy_records()

        self.assertGreater(moved, 0)
        self.assertLess(moved, 100)
        self.assertEqual(moved, len(expected))
        self.assertEqual(destination.items, expected)

        self.synchronize("b")

        self.assertTrue(migration.verify())

        for replica in self.states["b"]:
            self.assertEqual(replica.items, expected)

            for key in expected:
                self.assertEqual(
                    replica.timestamps[key],
                    source.timestamps[key],
                )

        self.assertEqual(len(source.items), 100)
        self.assertEqual(self.active.shards(), ["a"])

    def test_migrate_tombstone(self):
        source = self.states["a"][0]

        key = self.keys_for("b")[0]

        source.write("PUT", key, b"hello")
        source.write("DELETE", key)

        migration = self.make_migration()

        self.assertEqual(migration.copy_records(), 1)

        self.synchronize("b")

        self.assertTrue(migration.verify())

        for replica in self.states["b"]:
            self.assertNotIn(key, replica.items)
            self.assertIn(key, replica.versions)

            self.assertEqual(
                replica.timestamps[key],
                source.timestamps[key],
            )

    def test_update_after_snapshot(self):
        source = self.states["a"][0]
        destination = self.states["b"][0]
        key = self.keys_for("b")[0]

        source.write("PUT", key, b"original")

        migration = self.make_migration()
        migration.copy_records()

        self.assertEqual(
            destination.items[key], b"original"
        )

        source.write("PUT", key, b"updated")

        self.assertEqual(migration.final_sync(), 1)

        self.synchronize("b")
        self.assertTrue(migration.verify())

        for replica in self.states["b"]:
            self.assertEqual(
                replica.items[key], b"updated"
            )

            self.assertEqual(
                replica.timestamps[key],
                source.timestamps[key],
            )

        self.assertEqual(self.active.shards(), ["a"])

    def test_delete_after_snapshot(self):
        source = self.states["a"][0]
        key = self.keys_for("b")[0]

        source.write("PUT", key, b"original")

        migration = self.make_migration()
        migration.copy_records()

        source.write("DELETE", key)

        self.assertEqual(migration.final_sync(), 1)

        self.synchronize("b")
        self.assertTrue(migration.verify())

        for replica in self.states["b"]:
            self.assertNotIn(key, replica.items)
            self.assertIn(key, replica.versions)

            self.assertEqual(
                replica.timestamps[key],
                source.timestamps[key],
            )

    def test_create_after_snapshot(self):
        source = self.states["a"][0]
        key = self.keys_for("b")[0]

        migration = self.make_migration()

        self.assertEqual(migration.copy_records(), 0)

        source.write("PUT", key, b"new record")

        self.assertEqual(migration.final_sync(), 1)

        self.synchronize("b")
        self.assertTrue(migration.verify())

        for replica in self.states["b"]:
            self.assertEqual(
                replica.items[key], b"new record"
            )

    def test_ignore_unchanged_ownership_events(self):
        source = self.states["a"][0]
        destination = self.states["b"][0]

        moving_key = self.keys_for("b")[0]
        staying_key = self.keys_for("a")[0]

        source.write("PUT", moving_key, b"original")
        source.write("PUT", staying_key, b"original")

        migration = self.make_migration()
        migration.copy_records()

        source.write("PUT", moving_key, b"updated")
        source.write("PUT", staying_key, b"updated")

        self.assertEqual(migration.final_sync(), 1)

        self.synchronize("b")
        self.assertTrue(migration.verify())

        self.assertEqual(
            destination.items[moving_key], b"updated"
        )

        self.assertNotIn(
            staying_key, destination.items
        )

        self.assertEqual(
            source.items[staying_key], b"updated"
        )

        self.assertEqual(
            migration.final_sequences["a"],
            source.last_applied,
        )

    def test_no_changes_after_snapshot(self):
        source = self.states["a"][0]
        destination = self.states["b"][0]

        key = self.keys_for("b")[0]

        source.write("PUT", key, b"original")

        migration = self.make_migration()
        migration.copy_records()

        previous_version = destination.last_applied

        self.assertEqual(migration.final_sync(), 0)

        self.assertEqual(
            destination.last_applied,
            previous_version,
        )

        self.synchronize("b")
        self.assertTrue(migration.verify())

    def test_missing_event_prevents_final_sync(self):
        source = self.states["a"][0]
        destination = self.states["b"][0]

        key = self.keys_for("b")[0]

        source.write("PUT", key, b"original")

        migration = self.make_migration()
        migration.copy_records()

        source.write("PUT", key, b"second")
        source.write("PUT", key, b"third")

        # Simulate a missing event in persistent storage.
        with source.event_log.lock:
            source.event_log.events = [
                event
                for event in source.event_log.events
                if event["version"] != 2
            ]

        with self.assertRaises(MigrationError):
            migration.final_sync()

        self.assertEqual(
            destination.items[key], b"original"
        )

        self.assertEqual(self.active.shards(), ["a"])


if __name__ == "__main__":
    unittest.main()
