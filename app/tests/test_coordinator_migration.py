import threading
import time
import unittest

from concurrent.futures import ThreadPoolExecutor

from kvapp.coordinator import make_handler as coord_handler
from kvapp.migration import Migration, MigrationError
from kvapp.migration_controller import MigrationController
from kvapp.ring import Ring
from kvapp.shard import ShardState, make_handler as shard_handler
from kvapp.write_gate import WriteGate

from test_kvapp import start, call
from test_migration import MemoryEventLog


class ControlledMigration(Migration):
    """
    Execute real migration operations while allowing tests
    to control the timing of individual stages.
    """

    def __init__(
        self,
        active_ring,
        candidate_ring,
        shards,
        synchronize,
        block_copy=False,
        block_final=False,
        fail_final=False,
    ):
        super().__init__(
            active_ring,
            candidate_ring,
            shards,
        )

        self.synchronize_replicas = synchronize
        self.fail_final = fail_final

        self.copy_finished = threading.Event()
        self.final_started = threading.Event()

        self.copy_release = threading.Event()
        self.final_release = threading.Event()

        if not block_copy:
            self.copy_release.set()

        if not block_final:
            self.final_release.set()

    def copy_records(self):
        moved = super().copy_records()

        self.copy_finished.set()

        if not self.copy_release.wait(timeout=5):
            raise MigrationError(
                "Test initial copy timed out"
            )

        return moved

    def final_sync(self):
        self.final_started.set()

        if not self.final_release.wait(timeout=5):
            raise MigrationError(
                "Test final synchronization timed out"
            )

        if self.fail_final:
            raise MigrationError(
                "Injected final synchronization failure"
            )

        return super().final_sync()

    def verify(self, timeout=60, interval=0.5):
        # Replicate through the actual event log before
        # performing real HTTP replica verification.
        for shard_id in self.candidate_ring.shards():
            self.synchronize_replicas(shard_id)

        return super().verify(
            timeout=timeout,
            interval=interval,
        )


class TestCoordinatorMigration(unittest.TestCase):

    def setUp(self):
        self.servers = []
        self.shards = {}
        self.states = {}
        self.tables = {"test"}
        self.lock = threading.Lock()
        self.gate = WriteGate()
        self.epochs = {"a": 1, "b": 1}

        self.ring = Ring()
        self.ring.add("a")

        self.candidate = self.ring.copy()
        self.candidate.add("b")

        self.controlled_migration = None
        self.migration_options = {}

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
                write_epochs=self.epochs,
            )
        )

        self.servers.append(server)

        self.executor = ThreadPoolExecutor(max_workers=4)

        self.controller = MigrationController(
            ring=self.ring,
            shards=self.shards,
            lock=self.lock,
            write_gate=self.gate,
            migration_factory=self.make_controlled_migration,
            write_epochs=self.epochs,
        )

    def tearDown(self):
        if self.controlled_migration is not None:
            self.controlled_migration.copy_release.set()
            self.controlled_migration.final_release.set()

        self.executor.shutdown(wait=True)

        if self.controller.worker is not None:
            self.controller.worker.join(timeout=15)

        self.gate.resume()

        for server in self.servers:
            server.shutdown()
            server.server_close()

    def make_controlled_migration(
        self,
        active_ring,
        candidate_ring,
        shards,
    ):
        self.controlled_migration = ControlledMigration(
            active_ring,
            candidate_ring,
            shards,
            synchronize=self.synchronize,
            **self.migration_options,
        )

        return self.controlled_migration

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

    def wait_until(self, predicate, timeout=2):
        deadline = time.monotonic() + timeout

        while time.monotonic() < deadline:
            if predicate():
                return

            time.sleep(0.005)

        self.fail("Expected condition was not reached")

    def wait_for_waiting_writes(self, count=1, timeout=1):
        deadline = time.monotonic() + timeout

        while time.monotonic() < deadline:
            if self.gate.status()["waiting_writes"] == count:
                return

            time.sleep(0.005)

        self.fail("Expected writes did not enter the queue")

    def wait_for_copy(self):
        self.wait_until(
            lambda: (
                self.controlled_migration is not None
                and self.controlled_migration.copy_finished.is_set()
            )
        )

    def wait_for_final_sync(self):
        self.wait_until(
            lambda: (
                self.controlled_migration is not None
                and self.controlled_migration.final_started.is_set()
            )
        )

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

    def assert_completed(self, result, expected_shards):
        self.assertEqual(
            result["state"],
            "completed",
            result,
        )

        self.assertEqual(
            self.ring.shards(),
            expected_shards,
        )

        self.assertFalse(
            self.gate.status()["frozen"]
        )

        self.assertFalse(
            result["recovery_required"]
        )

        self.assertLessEqual(
            result["freeze_duration"],
            2.0,
        )

    # --------------------------------------------------
    # Existing write gate integration tests
    # --------------------------------------------------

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

    # --------------------------------------------------
    # Automatic migration controller integration tests
    # --------------------------------------------------

    def test_automatic_scale_up(self):
        expected = {}

        for index in range(40):
            key = f"scale-up-{index}"
            value = f"value-{index}".encode()

            self.assertEqual(
                call("PUT", self.item_url(key), value)[0],
                200,
            )

            expected[key] = value

        moving = {
            f"test/{key}": value
            for key, value in expected.items()
            if self.candidate.lookup(
                f"test/{key}".encode()
            ) == "b"
        }

        self.assertGreater(len(moving), 0)
        self.assertLess(len(moving), len(expected))

        result = self.controller.run(self.candidate)

        self.assert_completed(result, ["a", "b"])

        self.assertEqual(
            result["moved_records"],
            len(moving),
        )

        for replica in self.states["b"]:
            self.assertEqual(replica.items, moving)

        for key, value in expected.items():
            self.assertEqual(
                call("GET", self.item_url(key)),
                (200, value),
            )

    def test_automatic_scale_down(self):
        # Begin with two active logical shards.
        with self.lock:
            self.ring.add("b")

        expected = {}

        for index in range(40):
            key = f"scale-down-{index}"
            value = f"value-{index}".encode()

            self.assertEqual(
                call("PUT", self.item_url(key), value)[0],
                200,
            )

            expected[key] = value

        moving_count = len(
            self.states["b"][0].items
        )

        self.assertGreater(moving_count, 0)

        candidate = self.ring.copy()
        candidate.remove("b")

        result = self.controller.run(candidate)

        self.assert_completed(result, ["a"])

        self.assertEqual(
            result["moved_records"],
            moving_count,
        )

        expected_records = {
            f"test/{key}": value
            for key, value in expected.items()
        }

        for replica in self.states["a"]:
            self.assertEqual(
                replica.items,
                expected_records,
            )

        for key, value in expected.items():
            self.assertEqual(
                call("GET", self.item_url(key)),
                (200, value),
            )

    def test_concurrent_update_during_initial_copy(self):
        key = self.moving_key()
        pkey = f"test/{key}"
        url = self.item_url(key)

        self.assertEqual(
            call("PUT", url, b"original")[0],
            200,
        )

        self.migration_options["block_copy"] = True

        future = self.executor.submit(
            self.controller.run,
            self.candidate,
        )

        self.wait_for_copy()

        self.assertFalse(
            self.gate.status()["frozen"]
        )

        self.assertEqual(
            self.states["b"][0].items[pkey],
            b"original",
        )

        self.assertEqual(
            call("PUT", url, b"updated")[0],
            200,
        )

        self.assertEqual(
            call("GET", url),
            (200, b"updated"),
        )

        self.controlled_migration.copy_release.set()

        result = future.result(timeout=10)

        self.assert_completed(result, ["a", "b"])

        self.assertEqual(
            result["synchronized_events"],
            1,
        )

        for replica in self.states["b"]:
            self.assertEqual(
                replica.items[pkey],
                b"updated",
            )

        self.assertEqual(
            call("GET", url),
            (200, b"updated"),
        )

    def test_concurrent_delete_during_initial_copy(self):
        key = self.moving_key()
        pkey = f"test/{key}"
        url = self.item_url(key)

        self.assertEqual(
            call("PUT", url, b"original")[0],
            200,
        )

        self.migration_options["block_copy"] = True

        future = self.executor.submit(
            self.controller.run,
            self.candidate,
        )

        self.wait_for_copy()

        self.assertEqual(
            self.states["b"][0].items[pkey],
            b"original",
        )

        self.assertEqual(
            call("DELETE", url)[0],
            200,
        )

        self.assertEqual(
            call("GET", url)[0],
            404,
        )

        self.controlled_migration.copy_release.set()

        result = future.result(timeout=10)

        self.assert_completed(result, ["a", "b"])

        self.assertEqual(
            result["synchronized_events"],
            1,
        )

        for replica in self.states["b"]:
            self.assertNotIn(pkey, replica.items)
            self.assertIn(pkey, replica.versions)

            self.assertEqual(
                replica.timestamps[pkey],
                self.states["a"][0].timestamps[pkey],
            )

        self.assertEqual(
            call("GET", url)[0],
            404,
        )

        self.assertEqual(
            call("HEAD", url)[0],
            404,
        )

    def test_reads_remain_available_during_automatic_migration(self):
        key = self.moving_key()
        pkey = f"test/{key}"
        url = self.item_url(key)

        self.assertEqual(
            call("PUT", url, b"value")[0],
            200,
        )

        self.migration_options["block_copy"] = True
        self.migration_options["block_final"] = True

        future = self.executor.submit(
            self.controller.run,
            self.candidate,
        )

        self.wait_for_copy()

        # Read while the initial copy is in progress.
        self.assertEqual(
            call("GET", url),
            (200, b"value"),
        )

        self.assertFalse(
            self.gate.status()["frozen"]
        )

        self.controlled_migration.copy_release.set()

        self.wait_for_final_sync()

        self.assertTrue(
            self.gate.status()["frozen"]
        )

        self.assertEqual(
            self.ring.lookup(pkey.encode()),
            "a",
        )

        # Read while writes are frozen.
        read_future = self.executor.submit(
            call,
            "GET",
            url,
        )

        self.assertEqual(
            read_future.result(timeout=1),
            (200, b"value"),
        )

        self.assertEqual(
            call("HEAD", url)[0],
            200,
        )

        self.controlled_migration.final_release.set()

        result = future.result(timeout=10)

        self.assert_completed(result, ["a", "b"])

        # Read after automatic ring activation.
        self.assertEqual(
            self.ring.lookup(pkey.encode()),
            "b",
        )

        self.assertEqual(
            call("GET", url),
            (200, b"value"),
        )

    def test_failed_automatic_migration_preserves_original_owner(self):
        key = self.moving_key()
        pkey = f"test/{key}"
        url = self.item_url(key)

        self.assertEqual(
            call("PUT", url, b"original")[0],
            200,
        )

        self.migration_options["block_final"] = True
        self.migration_options["fail_final"] = True

        migration_future = self.executor.submit(
            self.controller.run,
            self.candidate,
        )

        self.wait_for_final_sync()

        self.assertTrue(
            self.gate.status()["frozen"]
        )

        write_future = self.executor.submit(
            call,
            "PUT",
            url,
            b"updated",
        )

        self.wait_for_waiting_writes()

        self.assertFalse(write_future.done())

        self.controlled_migration.final_release.set()

        result = migration_future.result(timeout=10)

        self.assertEqual(
            result["state"],
            "aborted",
        )

        self.assertTrue(
            result["recovery_required"]
        )

        self.assertFalse(
            self.gate.status()["frozen"]
        )

        self.assertEqual(
            self.ring.shards(),
            ["a"],
        )

        self.assertEqual(
            write_future.result(timeout=5)[0],
            200,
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
            self.gate.status()["waiting_writes"],
            0,
        )

        self.assertEqual(
            self.gate.status()["active_writes"],
            0,
        )


if __name__ == "__main__":
    unittest.main()
