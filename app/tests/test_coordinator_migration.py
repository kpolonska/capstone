import threading
import time
import unittest

from concurrent.futures import ThreadPoolExecutor

from kvapp.coordinator import make_handler as coord_handler
from kvapp.migration import Migration
from kvapp.ring import Ring
from kvapp.shard import ShardState, make_handler as shard_handler
from kvapp.write_gate import WriteGate

from test_kvapp import start, call
from test_migration import MemoryEventLog


class TestCoordinatorMigration(unittest.TestCase):

    def setUp(self):
        self.servers = []
        self.shards = {}
        self.states = {}
        self.tables = {"test"}
        self.lock = threading.Lock()
        self.gate = WriteGate()

        self.ring = Ring()
        self.ring.add("a")

        self.candidate = self.ring.copy()
        self.candidate.add("b")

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

                server, url = start(shard_handler(state))

                self.servers.append(server)
                self.states[shard_id].append(state)

                self.shards[shard_id][str(index)] = {
                    "role": (
                        "leader" if is_leader else "follower"
                    ),
                    "url": url,
                }

        server, self.url = start(
            coord_handler(
                self.ring,
                self.shards,
                self.tables,
                self.lock,
                write_gate=self.gate,
            )
        )

        self.servers.append(server)

        self.executor = ThreadPoolExecutor(max_workers=4)

    def tearDown(self):
        self.gate.resume()

        self.executor.shutdown(wait=True)

        for server in self.servers:
            server.shutdown()
            server.server_close()

    def item_url(self, key):
        return f"{self.url}/tables/test/items/{key}"

    def moving_key(self):
        for index in range(10000):
            key = f"key{index}"

            if self.candidate.lookup(
                f"test/{key}".encode()
            ) == "b":
                return key

        raise RuntimeError("Could not find moving key")

    def wait_for_waiting_writes(self, count=1, timeout=1):
        deadline = time.monotonic() + timeout

        while time.monotonic() < deadline:
            if self.gate.status()["waiting_writes"] == count:
                return

            time.sleep(0.005)

        self.fail("Expected writes did not enter the queue")

    def synchronize(self, shard_id):
        for state in self.states[shard_id][1:]:
            state.synchronize()

    def prepare_migration(self):
        migration = Migration(
            self.ring,
            self.candidate,
            self.shards,
        )

        migration.copy_records()

        self.synchronize("b")

        self.assertTrue(migration.verify())

        return migration

    def test_put_waits_during_freeze(self):
        key = "queued-put"
        url = self.item_url(key)

        self.assertTrue(self.gate.freeze())

        future = self.executor.submit(
            call,
            "PUT",
            url,
            b"value",
        )

        self.wait_for_waiting_writes()

        self.assertFalse(future.done())

        self.assertNotIn(
            f"test/{key}",
            self.states["a"][0].items,
        )

        self.gate.resume()

        self.assertEqual(future.result(timeout=5)[0], 200)

        self.assertEqual(
            self.states["a"][0].items[f"test/{key}"],
            b"value",
        )

        self.assertEqual(
            self.gate.status()["active_writes"],
            0,
        )

        self.assertEqual(
            self.gate.status()["waiting_writes"],
            0,
        )

    def test_delete_waits_during_freeze(self):
        key = "queued-delete"
        url = self.item_url(key)

        self.assertEqual(
            call("PUT", url, b"value")[0],
            200,
        )

        self.assertTrue(self.gate.freeze())

        future = self.executor.submit(
            call,
            "DELETE",
            url,
        )

        self.wait_for_waiting_writes()

        self.assertFalse(future.done())

        self.assertIn(
            f"test/{key}",
            self.states["a"][0].items,
        )

        self.gate.resume()

        self.assertEqual(future.result(timeout=5)[0], 200)

        self.assertNotIn(
            f"test/{key}",
            self.states["a"][0].items,
        )

        self.assertEqual(call("GET", url)[0], 404)

    def test_reads_continue_during_freeze(self):
        key = "available-read"
        url = self.item_url(key)

        self.assertEqual(
            call("PUT", url, b"value")[0],
            200,
        )

        self.assertTrue(self.gate.freeze())

        future = self.executor.submit(
            call,
            "GET",
            url,
        )

        self.assertEqual(
            future.result(timeout=1),
            (200, b"value"),
        )

        self.assertEqual(
            call("HEAD", url)[0],
            200,
        )

        self.assertTrue(
            self.gate.status()["frozen"]
        )

        self.assertEqual(
            self.gate.status()["waiting_writes"],
            0,
        )

        self.gate.resume()

    def test_queued_write_uses_new_owner_after_activation(self):
        key = self.moving_key()
        pkey = f"test/{key}"
        url = self.item_url(key)

        self.assertEqual(
            call("PUT", url, b"original")[0],
            200,
        )

        migration = self.prepare_migration()

        self.assertEqual(
            self.ring.lookup(pkey.encode()),
            "a",
        )

        self.assertEqual(
            self.states["b"][0].items[pkey],
            b"original",
        )

        self.assertTrue(self.gate.freeze())

        future = self.executor.submit(
            call,
            "PUT",
            url,
            b"updated",
        )

        self.wait_for_waiting_writes()

        self.assertFalse(future.done())

        self.assertEqual(
            migration.final_sync(),
            0,
        )

        self.assertTrue(
            migration.verify(timeout=1)
        )

        # Simulate successful ring activation.
        with self.lock:
            self.ring.add("b")

        self.gate.resume()

        self.assertEqual(future.result(timeout=5)[0], 200)

        self.assertEqual(
            self.ring.lookup(pkey.encode()),
            "b",
        )

        self.assertEqual(
            self.states["a"][0].items[pkey],
            b"original",
        )

        self.assertEqual(
            self.states["b"][0].items[pkey],
            b"updated",
        )

        self.assertEqual(
            call("GET", url),
            (200, b"updated"),
        )

    def test_queued_write_uses_original_owner_after_abort(self):
        key = self.moving_key()
        pkey = f"test/{key}"
        url = self.item_url(key)

        self.assertEqual(
            call("PUT", url, b"original")[0],
            200,
        )

        self.prepare_migration()

        self.assertTrue(self.gate.freeze())

        future = self.executor.submit(
            call,
            "PUT",
            url,
            b"updated",
        )

        self.wait_for_waiting_writes()

        self.assertFalse(future.done())

        # Simulate an aborted migration:
        # do not activate the candidate ring.
        self.gate.resume()

        self.assertEqual(future.result(timeout=5)[0], 200)

        self.assertEqual(
            self.ring.lookup(pkey.encode()),
            "a",
        )

        self.assertEqual(
            self.states["a"][0].items[pkey],
            b"updated",
        )

        self.assertEqual(
            self.states["b"][0].items[pkey],
            b"original",
        )

        self.assertEqual(
            call("GET", url),
            (200, b"updated"),
        )

        self.assertEqual(
            self.ring.shards(),
            ["a"],
        )


if __name__ == "__main__":
    unittest.main()
