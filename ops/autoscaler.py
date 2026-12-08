"""Latency-driven autoscaling service."""

import logging
import math
import os
import time

from prometheus_client import PrometheusClient
from scaling_policy import ScalingPolicy
from scaling_executor import ScalingExecutor


class Autoscaler:
    def __init__(self):
        capacity = os.environ.get(
            "SINGLE_SHARD_CAPACITY"
        )

        capacity = (
            float(capacity)
            if capacity
            else None
        )

        if capacity is not None and (
            not math.isfinite(capacity)
            or capacity <= 0
        ):
            raise ValueError(
                "Invalid single-shard capacity"
            )

        self.policy = ScalingPolicy(
            single_shard_capacity=capacity
        )

        self.prometheus = PrometheusClient()

        self.executor = ScalingExecutor(
            code_bucket=os.environ["CODE_BUCKET"]
        )

        self.enabled = (
            os.environ.get(
                "AUTOSCALING_ENABLED", "false"
            ).lower() == "true"
        )

        self.failed = False

    def _healthy(self, health):
        active = health["shards"]

        if active not in (["a"], ["a", "b"]):
            return False

        if health.get("metadata_recovery_required"):
            return False

        if health["migration"]["recovery_required"]:
            return False

        coordinator_up = self.prometheus.scalar(
            'sum(up{job="kv",role="coordinator"})'
        )

        if coordinator_up != 1:
            return False

        for shard in active:
            if health["replicas"].get(shard) != 3:
                return False

            epoch = health["write_epochs"].get(shard)

            if type(epoch) is not int or epoch < 1:
                return False

            up = self.prometheus.scalar(
                'sum(up{job="kv",'
                f'shard="{shard}"'
                "})"
            )

            ready = self.prometheus.scalar(
                "sum(kv_replica_ready"
                '{job="kv",'
                f'shard="{shard}"'
                "})"
            )

            if up != 3 or ready != 3:
                return False

        return True

    def _busy(self, health):
        migration = health["migration"]

        return (
            migration["worker_running"]
            or migration["state"] not in (
                "idle",
                "completed",
            )
            or health["write_gate"]["frozen"]
        )

    def tick(self):
        health = self.executor.health()

        measurements = self.prometheus.measurements()

        healthy = self._healthy(health)
        busy = self._busy(health)

        action = self.policy.evaluate(
            active_shards=len(health["shards"]),
            read_p99=measurements["read_p99"],
            write_p99=measurements["write_p99"],
            throughput=measurements["throughput"],
            healthy=healthy,
            busy=busy,
        )

        logging.info(
            "shards=%s read_p99=%s write_p99=%s "
            "throughput=%s healthy=%s busy=%s action=%s",
            health["shards"],
            measurements["read_p99"],
            measurements["write_p99"],
            measurements["throughput"],
            healthy,
            busy,
            action,
        )

        if action is None:
            return

        if not self.enabled:
            logging.info(
                "Observation mode: proposed %s",
                action,
            )

            self.policy.completed()
            return

        try:
            result = self.executor.execute(action)

            if result is not None:
                self.policy.completed()
            else:
                self.policy.reset()

        except Exception:
            self.failed = True
            self.policy.reset()

            logging.exception(
                "Scaling execution failed. "
                "Automatic scaling disabled until recovery."
            )

    def run(self):
        logging.info(
            "Autoscaler started. enabled=%s capacity=%s",
            self.enabled,
            self.policy.single_shard_capacity,
        )

        self.policy.completed()

        while True:
            started = time.monotonic()

            if not self.failed:
                try:
                    self.tick()

                except Exception:
                    self.policy.reset()

                    logging.exception(
                        "Autoscaling evaluation failed"
                    )

            elapsed = time.monotonic() - started

            time.sleep(
                max(
                    0,
                    self.policy.INTERVAL - elapsed,
                )
            )


def main():
    logging.basicConfig(
        level=logging.INFO,
        format=(
            "%(asctime)s %(levelname)s %(message)s"
        ),
    )

    Autoscaler().run()


if __name__ == "__main__":
    main()