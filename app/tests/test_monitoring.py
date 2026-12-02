import json
import threading
import unittest
import urllib.request
import urllib.error
import uuid

from http.server import ThreadingHTTPServer

from kvapp.metrics import Metrics
from kvapp.shard import ShardState
from kvapp.shard import make_handler as shard_handler
from kvapp.coordinator import make_handler as coord_handler
from kvapp.ring import Ring


class MonitoringTest(unittest.TestCase):

    def test_request_metrics(self):
        metrics = Metrics()
        metrics.observe_request("READ", 200, 0.025)
        metrics.observe_request("READ", 503, 3.0)

        registry = metrics.registry

        self.assertEqual(
            registry.get_sample_value(
                "kv_requests_total",
                {"operation": "READ", "status": "200"},
            ),
            1,
        )

        self.assertEqual(
            registry.get_sample_value(
                "kv_requests_total",
                {"operation": "READ", "status": "503"},
            ),
            1,
        )

        self.assertEqual(
            registry.get_sample_value(
                "kv_request_duration_seconds_count",
                {"operation": "READ"},
            ),
            2,
        )

    def test_registry_isolation(self):
        first = Metrics()
        second = Metrics()

        first.observe_request("READ", 200, 0.1)

        self.assertIsNone(
            second.registry.get_sample_value(
                "kv_requests_total",
                {"operation": "READ", "status": "200"},
            )
        )

    def test_replica_metrics(self):
        state = ShardState()
        registry = state.metrics.registry

        state.write("PUT", "key", b"value")

        self.assertEqual(
            registry.get_sample_value("kv_records"), 1
        )

        self.assertEqual(
            registry.get_sample_value(
                "kv_last_applied_sequence"
            ), 1
        )

        state.write("DELETE", "key")

        self.assertEqual(
            registry.get_sample_value("kv_records"), 0
        )

        self.assertEqual(
            registry.get_sample_value(
                "kv_last_applied_sequence"
            ), 2
        )

    def test_pending_event_timestamp(self):
        state = ShardState(is_leader=False)

        state.observe_pending_event(1000)

        registry = state.metrics.registry

        self.assertEqual(
            registry.get_sample_value(
                "kv_replication_pending_since_timestamp_seconds"
            ), 1000
        )

        self.assertEqual(
            registry.get_sample_value(
                "kv_replication_lag_known"
            ), 1
        )

        state.observe_pending_event(None)

        self.assertEqual(
            registry.get_sample_value(
                "kv_replication_lag_known"
            ), 0
        )

    def test_metrics_endpoint(self):
        metrics = Metrics()
        metrics.observe_request("READ", 200, 0.1)

        server, thread = metrics.start_server(port=0)

        try:
            url = (
                f"http://127.0.0.1:"
                f"{server.server_port}/metrics"
            )

            with urllib.request.urlopen(url, timeout=5) as r:
                output = r.read().decode()

            self.assertIn(
                'kv_requests_total{operation="READ",status="200"} 1.0',
                output,
            )

        finally:
            server.shutdown()
            server.server_close()

    def test_http_instrumentation_and_trace(self):
        state = ShardState()
        observed_traces = []

        class ObservedShard(shard_handler(state)):
            def do_PUT(self):
                observed_traces.append(self.trace_id)
                super().do_PUT()

        servers = []

        def start(handler):
            server = ThreadingHTTPServer(
                ("127.0.0.1", 0), handler
            )

            threading.Thread(
                target=server.serve_forever,
                daemon=True,
            ).start()

            servers.append(server)

            return (
                f"http://127.0.0.1:"
                f"{server.server_port}"
            )

        try:
            shard_url = start(ObservedShard)

            ring = Ring()
            ring.add("a")

            handler = coord_handler(
                ring,
                {
                    "a": {
                        "a-leader": {
                            "url": shard_url,
                            "role": "leader",
                        }
                    }
                },
                {"test"},
                threading.Lock(),
            )

            coord_url = start(handler)
            trace_id = str(uuid.uuid4())

            request = urllib.request.Request(
                f"{coord_url}/tables/test/items/key",
                data=b"value",
                method="PUT",
                headers={"X-Trace-ID": trace_id},
            )

            with urllib.request.urlopen(
                request, timeout=5
            ) as response:
                self.assertEqual(response.status, 200)
                self.assertEqual(
                    response.headers["X-Trace-ID"],
                    trace_id,
                )

            self.assertEqual(
                observed_traces, [trace_id]
            )

            for server in servers:
                server.shutdown()
                server.server_close()

            servers.clear()

            for metrics in (handler.metrics, state.metrics):
                self.assertEqual(
                    metrics.registry.get_sample_value(
                        "kv_requests_total",
                        {
                            "operation": "WRITE",
                            "status": "200",
                        },
                    ),
                    1,
                )

        finally:
            for server in servers:
                server.shutdown()
                server.server_close()


if __name__ == "__main__":
    unittest.main()
