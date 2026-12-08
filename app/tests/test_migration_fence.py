import threading
import time
import unittest

from kvapp.migration import Migration, MigrationError
from kvapp.migration_fence import MigrationFence
from kvapp.ring import Ring
from kvapp.shard import ShardState, make_handler
from kvapp.write_fence import WriteFenceError

from test_kvapp import start
from test_migration import MemoryEventLog


class TestMigrationFence(unittest.TestCase):

    def setUp(self):
        self.servers = []
        self.states = {}
        self.shards = {}

        self.lock = threading.Lock()
        self.epochs = {"a": 1, "b": 1}

        self.active = Ring()
        self.active.add("a")

        self.candidate = self.active.copy()
        self.candidate.add("b")

        for shard_id in ("a", "b"):
            self.shards[shard_id] = {}
            self.states[shard_id] = []

            log = MemoryEventLog()

            for index in range(3):
                state = ShardState(
                    event_log=log,
                    is_leader=(index == 0),
                )

                server, url = start(make_handler(state))

                self.servers.append(server)
                self.states[shard_id].append(state)

                self.shards[shard_id][str(index)] = {
                    "url": url,
                    "role": (
                        "leader" if index == 0
                        else "follower"
                    ),
                }

        self.migration = Migration(
            self.active,
            self.candidate,
            self.shards,
        )

        self.fence = MigrationFence(
            self.migration,
            self.epochs,
            self.lock,
        )

    def tearDown(self):
        for server in self.servers:
            server.shutdown()
            server.server_close()

    def deadline(self):
        return time.monotonic() + 2

    def test_source_barrier_established(self):
        self.fence.establish(self.deadline())

        status = self.states["a"][0].fence_status()

        self.assertEqual(status["epoch"], 2)
        self.assertTrue(status["fenced"])

    def test_coordinator_epoch_updated(self):
        self.fence.establish(self.deadline())

        self.assertEqual(
            self.epochs,
            {"a": 2, "b": 1},
        )

    def test_inactive_destination_not_fenced(self):
        self.fence.establish(self.deadline())

        status = self.states["b"][0].fence_status()

        self.assertEqual(status["epoch"], 1)
        self.assertFalse(status["fenced"])

    def test_barrier_release(self):
        self.fence.establish(self.deadline())
        self.fence.release(self.deadline())

        status = self.states["a"][0].fence_status()

        self.assertEqual(status["epoch"], 2)
        self.assertFalse(status["fenced"])
        self.assertTrue(self.fence.resolved())

    def test_old_write_rejected_after_release(self):
        self.fence.establish(self.deadline())
        self.fence.release(self.deadline())

        with self.assertRaises(WriteFenceError):
            self.states["a"][0].write(
                "PUT",
                "test/X",
                b"old-request",
                epoch=1,
            )

    def test_new_write_accepted_after_release(self):
        self.fence.establish(self.deadline())
        self.fence.release(self.deadline())

        self.states["a"][0].write(
            "PUT",
            "test/X",
            b"new-request",
            epoch=2,
        )

        self.assertEqual(
            self.states["a"][0].items["test/X"],
            b"new-request",
        )

    def test_scale_down_fences_both_sources(self):
        active = self.candidate.copy()
        candidate = active.copy()
        candidate.remove("b")

        migration = Migration(
            active,
            candidate,
            self.shards,
        )

        fence = MigrationFence(
            migration,
            self.epochs,
            self.lock,
        )

        fence.establish(self.deadline())

        self.assertEqual(
            self.epochs,
            {"a": 2, "b": 2},
        )

        for shard_id in ("a", "b"):
            self.assertTrue(
                self.states[shard_id][0]
                .fence_status()["fenced"]
            )

        fence.release(self.deadline())

        self.assertTrue(fence.resolved())

    def test_expired_deadline_prevents_establishment(self):
        with self.assertRaises(MigrationError):
            self.fence.establish(
                time.monotonic() - 1
            )

        self.assertEqual(self.epochs["a"], 1)

        self.assertFalse(
            self.states["a"][0].fence_status()["fenced"]
        )

    def test_unreleased_barrier_is_unresolved(self):
        self.fence.establish(self.deadline())

        self.assertFalse(self.fence.resolved())

        self.assertEqual(
            self.fence.status()["unreleased"],
            ["a"],
        )

    def test_missing_epoch_rejected(self):
        del self.epochs["a"]

        with self.assertRaises(MigrationError):
            self.fence.establish(self.deadline())

        self.assertFalse(
            self.states["a"][0].fence_status()["fenced"]
        )

    def test_expired_release_deadline_remains_unresolved(self):
        self.fence.establish(self.deadline())

        with self.assertRaises(MigrationError):
            self.fence.release(
                time.monotonic() - 1
            )

        self.assertFalse(self.fence.resolved())

        self.assertTrue(
            self.states["a"][0].fence_status()["fenced"]
        )


if __name__ == "__main__":
    unittest.main()
