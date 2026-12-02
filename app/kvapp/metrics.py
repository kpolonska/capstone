"""Prometheus metrics for the coordinator and shard replicas."""

from prometheus_client import (
    CollectorRegistry,
    Counter,
    Gauge,
    Histogram,
    generate_latest,
    start_http_server,
    CONTENT_TYPE_LATEST,
)


class Metrics:
    def __init__(self):
        self.registry = CollectorRegistry()

        self.requests = Counter(
            "kv_requests_total",
            "Total application HTTP requests",
            ["operation", "status"],
            registry=self.registry,
        )

        self.request_duration = Histogram(
            "kv_request_duration_seconds",
            "Application request duration in seconds",
            ["operation"],
            buckets=(
                0.001, 0.005, 0.01, 0.025,
                0.05, 0.1, 0.2, 0.3,
                0.5, 0.75, 1.0, 1.5,
                2.0, 3.0, 5.0, 10.0,
            ),
            registry=self.registry,
        )

        self.records = Gauge(
            "kv_records",
            "Number of records stored on the replica",
            registry=self.registry,
        )

        self.last_applied = Gauge(
            "kv_last_applied_sequence",
            "Last applied replication event sequence",
            registry=self.registry,
        )

        self.replication_errors = Counter(
            "kv_replication_errors_total",
            "Total replication synchronization failures",
            registry=self.registry,
        )

        self.replica_ready = Gauge(
            "kv_replica_ready",
            "Whether the replica is ready to serve requests",
            registry=self.registry,
        )

        self.last_sync_timestamp = Gauge(
            "kv_last_sync_timestamp_seconds",
            "Unix timestamp of the last successful synchronization",
            registry=self.registry,
        )

        self.pending_since = Gauge(
            "kv_replication_pending_since_timestamp_seconds",
            "Timestamp of the oldest known unapplied event",
            registry=self.registry,
        )

        self.lag_known = Gauge(
            "kv_replication_lag_known",
            "Whether replication lag information is reliable",
            registry=self.registry,
        )

    def observe_request(self, operation, status, duration):
        self.requests.labels(
            operation=operation,
            status=str(status),
        ).inc()

        self.request_duration.labels(
            operation=operation,
        ).observe(duration)

    def update_replica(self, records, last_applied, ready):
        self.records.set(records)
        self.last_applied.set(last_applied)
        self.replica_ready.set(int(ready))

    def render(self):
        return generate_latest(self.registry), CONTENT_TYPE_LATEST


    def start_server(self, port=9100):
        return start_http_server(
            port,
            addr="0.0.0.0",
            registry=self.registry,
        )
