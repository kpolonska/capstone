import json
import threading
import unittest

from kvapp.coordinator import make_handler as coordinator_handler
from kvapp.shard import ShardState, make_handler as shard_handler
from kvapp.ring import Ring
from kvapp.write_gate import WriteGate

from test_kvapp import start, call
from test_migration import MemoryEventLog


class TestCoordinatorFencing(unittest.TestCase):

    def setUp(self):
        self.servers = []
        self.received_epochs = []

        self.state = ShardState(
            event_log=MemoryEventLog(),
            is_leader=True,
        )

        original_handler = shard_handler(self.state)
        received_epochs = self.received_epochs

        class RecordingHandler(original_handler):

            def do_PUT(self):
                received_epochs.append(
                    self.headers.get("X-Write-Epoch")
                )
                super().do_PUT()

            def do_DELETE(self):
                received_epochs.append(
                    self.headers.get("X-Write-Epoch")
                )
                super().do_DELETE()

        server, shard_url = start(RecordingHandler)
        self.servers.append(server)

        self.ring = Ring()
        self.ring.add("a")

        self.shards = {
            "a": {
                "0": {
                    "url": shard_url,
                    "role": "leader",
                }
            }
        }

        self.tables = {"test"}
        self.lock = threading.Lock()
        self.gate = WriteGate()
        self.epochs = {"a": 1}

        handler = coordinator_handler(
            self.ring,
            self.shards,
            self.tables,
            self.lock,
            write_gate=self.gate,
            write_epochs=self.epochs,
        )

        server, self.url = start(handler)
        self.servers.append(server)

        self.item_url = (
            self.url + "/tables/test/items/X"
        )

    def tearDown(self):
        for server in self.servers:
            server.shutdown()
            server.server_close()

    def advance_epoch(self):
        self.state.establish_barrier(
            "migration-1", 1
        )

        self.state.release_barrier(
            "migration-1", 2
        )

    def test_put_forwards_epoch(self):
        status, _ = call(
            "PUT", self.item_url, b"100"
        )

        self.assertEqual(status, 200)
        self.assertEqual(self.received_epochs, ["1"])

    def test_delete_forwards_epoch(self):
        self.assertEqual(
            call("PUT", self.item_url, b"100")[0],
            200,
        )

        self.assertEqual(
            call("DELETE", self.item_url)[0],
            200,
        )

        self.assertEqual(
            self.received_epochs,
            ["1", "1"],
        )

    def test_updated_epoch_forwarded(self):
        self.advance_epoch()

        with self.lock:
            self.epochs["a"] = 2

        status, _ = call(
            "PUT", self.item_url, b"200"
        )

        self.assertEqual(status, 200)
        self.assertEqual(self.received_epochs, ["2"])
        self.assertEqual(
            self.state.items["test/X"],
            b"200",
        )

    def test_stale_coordinator_epoch_rejected(self):
        self.advance_epoch()

        status, _ = call(
            "PUT", self.item_url, b"200"
        )

        self.assertEqual(status, 503)
        self.assertEqual(self.received_epochs, ["1"])
        self.assertNotIn("test/X", self.state.items)

    def test_missing_epoch_fails_safely(self):
        with self.lock:
            del self.epochs["a"]

        status, _ = call(
            "PUT", self.item_url, b"200"
        )

        self.assertEqual(status, 503)
        self.assertEqual(self.received_epochs, [])

    def test_health_reports_current_epochs(self):
        self.advance_epoch()

        with self.lock:
            self.epochs["a"] = 2

        status, body = call(
            "GET", self.url + "/health"
        )

        self.assertEqual(status, 200)

        self.assertEqual(
            json.loads(body)["write_epochs"],
            {"a": 2},
        )

    def test_registration_preserves_epoch(self):
        self.advance_epoch()

        with self.lock:
            self.epochs["a"] = 2

        payload = json.dumps(
            {
                "id": "a",
                "replica_id": "0",
                "role": "leader",
                "url": self.shards["a"]["0"]["url"],
            }
        ).encode()

        status, _ = call(
            "POST",
            self.url + "/shards",
            payload,
        )

        self.assertEqual(status, 201)
        self.assertEqual(self.epochs["a"], 2)

    def test_new_shard_starts_at_epoch_one(self):
        payload = json.dumps(
            {
                "id": "b",
                "replica_id": "0",
                "role": "leader",
                "url": "http://127.0.0.1:9999",
                "activate": False,
            }
        ).encode()

        status, _ = call(
            "POST",
            self.url + "/shards",
            payload,
        )

        self.assertEqual(status, 201)
        self.assertEqual(self.epochs["b"], 1)
        self.assertEqual(self.ring.shards(), ["a"])

    def test_fenced_write_releases_gate(self):
        self.state.establish_barrier(
            "migration-1", 1
        )

        status, _ = call(
            "PUT", self.item_url, b"200"
        )

        self.assertEqual(status, 503)

        self.assertEqual(
            self.gate.status()["active_writes"],
            0,
        )


if __name__ == "__main__":
    unittest.main()
