import json
import unittest
import urllib.request
import urllib.error

from kvapp.shard import ShardState, make_handler
from test_kvapp import start
from test_migration import MemoryEventLog


class TestShardFencing(unittest.TestCase):

    def setUp(self):
        self.log = MemoryEventLog()

        self.state = ShardState(
            event_log=self.log,
            is_leader=True,
        )

        self.server, self.url = start(
            make_handler(self.state)
        )

    def tearDown(self):
        self.server.shutdown()
        self.server.server_close()

    def request(self, method, path, body=None, epoch=None):
        headers = {}

        if epoch is not None:
            headers["X-Write-Epoch"] = str(epoch)

        if isinstance(body, dict):
            body = json.dumps(body).encode()
            headers["Content-Type"] = "application/json"

        req = urllib.request.Request(
            self.url + path,
            data=body,
            method=method,
            headers=headers,
        )

        try:
            with urllib.request.urlopen(
                req, timeout=5
            ) as response:
                return response.status, response.read()

        except urllib.error.HTTPError as exc:
            return exc.code, exc.read()

    def establish(self):
        status, body = self.request(
            "POST",
            "/migration/fence/establish",
            {
                "migration_id": "migration-1",
                "expected_epoch": 1,
            },
        )

        self.assertEqual(status, 200)

        result = json.loads(body)

        self.assertEqual(result["epoch"], 2)
        self.assertTrue(result["fenced"])

    def release(self):
        status, body = self.request(
            "POST",
            "/migration/fence/release",
            {
                "migration_id": "migration-1",
                "epoch": 2,
            },
        )

        self.assertEqual(status, 200)
        self.assertFalse(json.loads(body)["fenced"])

    def put_original(self):
        status, _ = self.request(
            "PUT", "/data/test/X", b"100", epoch=1
        )

        self.assertEqual(status, 200)

    def test_current_epoch_write_accepted(self):
        self.put_original()

        self.assertEqual(
            self.state.items["test/X"],
            b"100",
        )

    def test_barrier_rejects_old_epoch(self):
        self.put_original()
        self.establish()

        status, _ = self.request(
            "PUT", "/data/test/X", b"200", epoch=1
        )

        self.assertEqual(status, 409)
        self.assertEqual(self.state.items["test/X"], b"100")
        self.assertEqual(self.state.last_applied, 1)

    def test_barrier_rejects_new_epoch(self):
        self.put_original()
        self.establish()

        status, _ = self.request(
            "PUT", "/data/test/X", b"200", epoch=2
        )

        self.assertEqual(status, 409)
        self.assertEqual(self.state.last_applied, 1)

    def test_reads_available_during_barrier(self):
        self.put_original()
        self.establish()

        self.assertEqual(
            self.request("GET", "/data/test/X"),
            (200, b"100"),
        )

        self.assertEqual(
            self.request("HEAD", "/data/test/X")[0],
            200,
        )

    def test_old_write_rejected_after_release(self):
        self.put_original()
        self.establish()
        self.release()

        status, _ = self.request(
            "PUT", "/data/test/X", b"200", epoch=1
        )

        self.assertEqual(status, 409)
        self.assertEqual(self.state.items["test/X"], b"100")
        self.assertEqual(self.state.last_applied, 1)

    def test_new_write_accepted_after_release(self):
        self.put_original()
        self.establish()
        self.release()

        status, _ = self.request(
            "PUT", "/data/test/X", b"200", epoch=2
        )

        self.assertEqual(status, 200)
        self.assertEqual(self.state.items["test/X"], b"200")
        self.assertEqual(self.state.last_applied, 2)

    def test_old_delete_rejected_after_release(self):
        self.put_original()
        self.establish()
        self.release()

        status, _ = self.request(
            "DELETE", "/data/test/X", epoch=1
        )

        self.assertEqual(status, 409)
        self.assertEqual(self.state.items["test/X"], b"100")
        self.assertEqual(self.state.last_applied, 1)

    def test_new_delete_accepted_after_release(self):
        self.put_original()
        self.establish()
        self.release()

        status, _ = self.request(
            "DELETE", "/data/test/X", epoch=2
        )

        self.assertEqual(status, 200)
        self.assertNotIn("test/X", self.state.items)
        self.assertEqual(self.state.last_applied, 2)

    def test_missing_epoch_cannot_bypass_fence(self):
        self.put_original()
        self.establish()
        self.release()

        status, _ = self.request(
            "PUT", "/data/test/X", b"200"
        )

        self.assertEqual(status, 409)
        self.assertEqual(self.state.items["test/X"], b"100")

    def test_invalid_epoch_rejected(self):
        status, _ = self.request(
            "PUT", "/data/test/X", b"200", epoch="invalid"
        )

        self.assertEqual(status, 400)
        self.assertEqual(self.state.last_applied, 0)

    def test_fence_status_endpoint(self):
        self.establish()

        status, body = self.request(
            "GET", "/migration/fence"
        )

        self.assertEqual(status, 200)

        self.assertEqual(
            json.loads(body),
            {
                "epoch": 2,
                "fenced": True,
                "migration_id": "migration-1",
            },
        )

    def test_rejected_write_does_not_enter_event_log(self):
        self.put_original()
        self.establish()
        self.release()

        status, _ = self.request(
            "PUT", "/data/test/X", b"200", epoch=1
        )

        self.assertEqual(status, 409)

        events = list(self.log.read_after(0))

        self.assertEqual(len(events), 1)
        self.assertEqual(events[0]["value"], b"100")

    def test_rejected_write_does_not_mark_shard_failed(self):
        self.put_original()
        self.establish()

        status, _ = self.request(
            "PUT", "/data/test/X", b"200", epoch=1
        )

        self.assertEqual(status, 409)
        self.assertFalse(self.state.write_failed)

        self.assertEqual(
            self.request("GET", "/health")[0],
            200,
        )


if __name__ == "__main__":
    unittest.main()
