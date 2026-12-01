import json
import threading
import unittest
import urllib.error
import urllib.request

from http.server import ThreadingHTTPServer

from kvapp.coordinator import make_handler as coord_handler
from kvapp.ring import Ring
from kvapp.shard import ShardState, make_handler as shard_handler
from kvapp.xxh64 import xxh64


def start(handler):
    server = ThreadingHTTPServer(("127.0.0.1", 0), handler)

    threading.Thread(
        target=server.serve_forever,
        daemon=True,
    ).start()

    return server, f"http://127.0.0.1:{server.server_address[1]}"


def call(method, url, body=None):
    req = urllib.request.Request(
        url,
        data=body,
        method=method,
    )

    try:
        with urllib.request.urlopen(req, timeout=5) as r:
            return r.status, r.read()

    except urllib.error.HTTPError as e:
        with e:
            return e.code, b""


class Xxh64Test(unittest.TestCase):
    def test_reference_vectors(self):
        self.assertEqual(xxh64(b""), 0xEF46DB3751D8E999)
        self.assertEqual(xxh64(b"abc"), 0x44BC2CF5AD770999)

    def test_long_input_is_deterministic(self):
        data = bytes(range(256)) * 3

        self.assertEqual(xxh64(data), xxh64(data))
        self.assertNotEqual(xxh64(data), xxh64(data[:-1]))


class RingTest(unittest.TestCase):
    def test_two_shards_split_100k_keys_near_half(self):
        ring = Ring()
        ring.add("a")
        ring.add("b")

        count_a = sum(
            ring.lookup(f"t/key{i}".encode()) == "a"
            for i in range(100_000)
        )

        share = count_a / 100_000

        self.assertTrue(
            0.40 <= share <= 0.60,
            f"shard a share was {share:.3f}",
        )

    def test_adding_a_shard_moves_only_some_keys(self):
        ring = Ring()
        ring.add("a")
        ring.add("b")

        before = {
            i: ring.lookup(f"t/k{i}".encode())
            for i in range(10_000)
        }

        ring.add("c")

        moved = sum(
            before[i] != ring.lookup(f"t/k{i}".encode())
            for i in range(10_000)
        )

        self.assertLess(moved / 10_000, 0.5)


class EndToEndTest(unittest.TestCase):
    def setUp(self):
        self.ring = Ring()
        self.registry = {}
        self.tables = set()
        self.lock = threading.Lock()

        self.states = {}
        self.shards = {}
        self.servers = []

        self.coord, self.url = start(
            coord_handler(
                self.ring,
                self.registry,
                self.tables,
                self.lock,
            )
        )

        self.servers.append(self.coord)

        for sid in ("a", "b"):
            self.states[sid] = {}
            self.shards[sid] = {}

            for replica_id, role in (
                ("leader", "leader"),
                ("follower1", "follower"),
                ("follower2", "follower"),
            ):
                state = ShardState(
                    is_leader=(role == "leader"),
                )

                server, url = start(shard_handler(state))

                self.states[sid][replica_id] = state
                self.shards[sid][replica_id] = (server, url)
                self.servers.append(server)

                registration = {
                    "id": sid,
                    "replica_id": f"{sid}-{replica_id}",
                    "role": role,
                    "url": url,
                }

                status, _ = call(
                    "POST",
                    f"{self.url}/shards",
                    json.dumps(registration).encode(),
                )

                self.assertEqual(status, 201)

    def tearDown(self):
        for server in self.servers:
            server.shutdown()
            server.server_close()

    def test_crud_through_coordinator(self):
        self.assertEqual(
            call("PUT", f"{self.url}/tables/users")[0],
            200,
        )

        base = f"{self.url}/tables/users/items/alice"

        self.assertEqual(call("PUT", base, b"hello")[0], 200)
        self.assertEqual(call("GET", base), (200, b"hello"))
        self.assertEqual(call("HEAD", base)[0], 200)
        self.assertEqual(call("DELETE", base)[0], 200)
        self.assertEqual(call("GET", base)[0], 404)

    def test_missing_table_is_rejected(self):
        self.assertEqual(
            call(
                "PUT",
                f"{self.url}/tables/nope/items/x",
                b"v",
            )[0],
            404,
        )

    def test_items_spread_across_both_shards(self):
        call("PUT", f"{self.url}/tables/t")

        for i in range(200):
            call(
                "PUT",
                f"{self.url}/tables/t/items/k{i}",
                b"v",
            )

        counts = [
            len(self.states[sid]["leader"].items)
            for sid in ("a", "b")
        ]

        self.assertEqual(sum(counts), 200)
        self.assertTrue(all(c > 0 for c in counts), counts)

    def test_replica_registration(self):
        status, body = call("GET", f"{self.url}/shards")

        self.assertEqual(status, 200)

        registered = json.loads(body)["shards"]

        self.assertEqual(len(registered), 2)
        self.assertEqual(len(registered["a"]), 3)
        self.assertEqual(len(registered["b"]), 3)

        self.assertEqual(set(self.ring.shards()), {"a", "b"})

    def test_writes_go_only_to_leader(self):
        call("PUT", f"{self.url}/tables/t")

        base = f"{self.url}/tables/t/items/key1"
        pkey = "t/key1"

        self.assertEqual(call("PUT", base, b"value")[0], 200)

        sid = self.ring.lookup(pkey.encode())

        self.assertEqual(
            self.states[sid]["leader"].items[pkey],
            b"value",
        )

        self.assertNotIn(
            pkey,
            self.states[sid]["follower1"].items,
        )

        self.assertNotIn(
            pkey,
            self.states[sid]["follower2"].items,
        )

    def test_follower_rejects_direct_write(self):
        _, url = self.shards["a"]["follower1"]

        status, _ = call(
            "PUT",
            f"{url}/data/test",
            b"value",
        )

        self.assertEqual(status, 403)

    def test_quorum_returns_latest_version(self):
        call("PUT", f"{self.url}/tables/t")

        pkey = "t/key1"
        base = f"{self.url}/tables/t/items/key1"
        sid = self.ring.lookup(pkey.encode())

        self.assertEqual(call("PUT", base, b"old")[0], 200)

        for replica_id in ("follower1", "follower2"):
            self.states[sid][replica_id].apply_event({
                "version": 1,
                "op": "PUT",
                "key": pkey,
                "value": b"old",
            })

        self.assertEqual(call("PUT", base, b"new")[0], 200)

        self.assertEqual(
            call("GET", base),
            (200, b"new"),
        )

    def test_quorum_respects_latest_deletion(self):
        call("PUT", f"{self.url}/tables/t")

        pkey = "t/key1"
        base = f"{self.url}/tables/t/items/key1"
        sid = self.ring.lookup(pkey.encode())

        self.assertEqual(call("PUT", base, b"value")[0], 200)

        for replica_id in ("follower1", "follower2"):
            self.states[sid][replica_id].apply_event({
                "version": 1,
                "op": "PUT",
                "key": pkey,
                "value": b"value",
            })

        self.assertEqual(call("DELETE", base)[0], 200)

        self.assertEqual(call("GET", base)[0], 404)
        self.assertEqual(call("HEAD", base)[0], 404)

    def test_quorum_fails_when_replica_unavailable(self):
        call("PUT", f"{self.url}/tables/t")

        pkey = "t/key1"
        base = f"{self.url}/tables/t/items/key1"
        sid = self.ring.lookup(pkey.encode())

        self.assertEqual(call("PUT", base, b"value")[0], 200)

        server, _ = self.shards[sid]["follower1"]

        server.shutdown()
        server.server_close()
        self.servers.remove(server)

        self.assertEqual(call("GET", base)[0], 503)

        # Writes still succeed because W = 1.
        self.assertEqual(call("PUT", base, b"new")[0], 200)


if __name__ == "__main__":
    unittest.main()