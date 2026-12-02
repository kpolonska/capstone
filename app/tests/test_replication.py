import os
import tempfile
import unittest

from kvapp.shard import ShardState


class FakeEventLog:
    def __init__(self):
        self.events = []
        self.read_offsets = []

    def append(self, version, op, key, value=None, timestamp=0):
        event = {
            "version": version,
            "op": op,
            "key": key,
            "timestamp": timestamp,
        }

        if value is not None:
            event["value"] = value

        self.events.append(event)

    def read_after(self, version):
        self.read_offsets.append(version)

        for event in self.events:
            if event["version"] > version:
                yield event


class ReplicationTest(unittest.TestCase):

    def setUp(self):
        self.log = FakeEventLog()

        self.leader = ShardState(
            event_log=self.log,
            is_leader=True,
        )

        self.follower = ShardState(
            event_log=self.log,
            is_leader=False,
        )

    def test_leader_write(self):
        version = self.leader.write("PUT", "key1", b"hello")

        self.assertEqual(version, 1)
        self.assertEqual(self.leader.items["key1"], b"hello")
        self.assertEqual(self.leader.versions["key1"], 1)
        self.assertEqual(len(self.log.events), 1)
        self.assertEqual(self.log.events[0]["value"], b"hello")

    def test_follower_synchronization(self):
        self.leader.write("PUT", "key1", b"hello")

        self.assertNotIn("key1", self.follower.items)

        self.follower.synchronize()

        self.assertEqual(self.follower.items["key1"], b"hello")
        self.assertEqual(self.follower.last_applied, 1)

        self.leader.write("PUT", "key1", b"updated")
        self.follower.synchronize()

        self.assertEqual(self.follower.items["key1"], b"updated")
        self.assertEqual(self.follower.last_applied, 2)
        self.assertEqual(self.log.read_offsets, [0, 1])

    def test_follower_rejects_writes(self):
        with self.assertRaises(PermissionError):
            self.follower.write("PUT", "key1", b"hello")

        self.assertEqual(len(self.log.events), 0)

    def test_delete_replication(self):
        self.leader.write("PUT", "key1", b"hello")
        self.follower.synchronize()

        self.leader.write("DELETE", "key1")
        self.follower.synchronize()

        self.assertNotIn("key1", self.leader.items)
        self.assertNotIn("key1", self.follower.items)

        self.assertEqual(self.leader.versions["key1"], 2)
        self.assertEqual(self.follower.versions["key1"], 2)

    def test_restart_recovery(self):
        with tempfile.TemporaryDirectory() as directory:
            path = os.path.join(directory, "events.jsonl")

            follower = ShardState(
                event_log=self.log,
                is_leader=False,
                local_path=path,
            )

            self.leader.write("PUT", "key1", b"hello")
            follower.synchronize()

            self.assertEqual(follower.last_applied, 1)

            # Follower goes offline.
            del follower

            self.leader.write("PUT", "key2", b"world")
            self.leader.write("DELETE", "key1")

            # Follower restarts.
            restarted = ShardState(
                event_log=self.log,
                is_leader=False,
                local_path=path,
            )

            restarted.restore()

            self.assertEqual(restarted.last_applied, 3)
            self.assertNotIn("key1", restarted.items)
            self.assertEqual(restarted.items["key2"], b"world")
            self.assertEqual(restarted.versions["key1"], 3)

            # Only missing events were requested.
            self.assertEqual(self.log.read_offsets[-1], 1)


if __name__ == "__main__":
    unittest.main()