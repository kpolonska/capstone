import threading
import unittest

from unittest.mock import patch

from kvapp.shard import make_handler as shard_handler
from test_kvapp import start, call
from test_coordinator_migration import TestCoordinatorMigration


class TestDelayedWrite(unittest.TestCase):

    def setUp(self):
        self.cluster = TestCoordinatorMigration()
        self.cluster.setUp()

        self.write_arrived = threading.Event()
        self.release_write = threading.Event()
        self.write_committed = threading.Event()

    def tearDown(self):
        self.release_write.set()
        self.cluster.tearDown()

    def test_delayed_write_after_migration(self):
        cluster = self.cluster

        key = cluster.moving_key()
        pkey = f"test/{key}"
        url = cluster.item_url(key)

        source = cluster.states["a"][0]

        original_handler = shard_handler(source)

        write_arrived = self.write_arrived
        release_write = self.release_write
        write_committed = self.write_committed

        class DelayedHandler(original_handler):

            def do_PUT(self):
                if write_arrived.is_set():
                    if not release_write.wait(timeout=15):
                        return

                    try:
                        super().do_PUT()
                    finally:
                        write_committed.set()

                else:
                    super().do_PUT()

        server, delayed_url = start(DelayedHandler)

        cluster.servers.append(server)

        with cluster.lock:
            cluster.shards["a"]["0"]["url"] = delayed_url

        # 1. Store the original value.
        self.assertEqual(
            call("PUT", url, b"100")[0],
            200,
        )

        # 2. Delay subsequent writes before they acquire
        #    the shard's write lock.
        self.write_arrived.set()

        # Shorten the coordinator timeout for this test.
        with patch(
            "kvapp.coordinator.SHARD_TIMEOUT",
            0.5,
        ):
            status, _ = call("PUT", url, b"200")

        # 3. The coordinator has stopped waiting.
        self.assertEqual(status, 503)

        self.assertEqual(
            cluster.gate.status()["active_writes"],
            0,
        )

        self.assertEqual(
            source.items[pkey],
            b"100",
        )

        # 4. Perform actual automatic migration.
        result = cluster.controller.run(
            cluster.candidate
        )

        self.assertEqual(
            result["state"],
            "completed",
            result,
        )

        self.assertEqual(
            cluster.ring.lookup(pkey.encode()),
            "b",
        )

        self.assertEqual(
            call("GET", url),
            (200, b"100"),
        )

        # 5. Allow the original delayed write to execute.
        self.release_write.set()

        self.assertTrue(
            self.write_committed.wait(timeout=5),
            "Delayed write did not finish",
        )

        cluster.synchronize("a")

        source_value = source.items[pkey]
        destination_value = cluster.states["b"][0].items[pkey]

        read_status, returned_value = call("GET", url)

        print("\n--- Delayed write experiment ---")
        print("Active owner:", cluster.ring.lookup(pkey.encode()))
        print("Shard A value:", source_value)
        print("Shard B value:", destination_value)
        print("Coordinator GET:", returned_value)
        print("GET status:", read_status)

        # A safe implementation must either reject the
        # outdated write or preserve its committed value.
        if source_value == b"200":
            self.assertEqual(
                returned_value,
                b"200",
                "Delayed committed write was stranded "
                "on the previous owner",
            )


if __name__ == "__main__":
    unittest.main()
