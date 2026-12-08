import math
import time


class ScalingPolicy:
    INTERVAL = 5
    WINDOW = 60

    READ_HIGH = 1.0
    WRITE_HIGH = 0.5

    READ_LOW = 0.5
    WRITE_LOW = 0.25

    UP_DURATION = 30
    DOWN_DURATION = 120
    COOLDOWN = 60

    def __init__(self, single_shard_capacity=None):
        self.single_shard_capacity = single_shard_capacity
        self.high_since = None
        self.low_since = None
        self.cooldown_until = 0
        self.last_evaluation = None

    def reset(self):
        self.high_since = None
        self.low_since = None

    def completed(self):
        self.reset()
        self.cooldown_until = (
            time.monotonic() + self.COOLDOWN
        )

    @staticmethod
    def valid(value):
        return (
            value is not None
            and math.isfinite(value)
            and value >= 0
        )

    def evaluate(
        self,
        active_shards,
        read_p99,
        write_p99,
        throughput,
        healthy=True,
        busy=False,
    ):
        now = time.monotonic()

        if (
            self.last_evaluation is not None
            and now - self.last_evaluation > self.INTERVAL * 3
        ):
            self.reset()

        self.last_evaluation = now

        if (
            not healthy
            or busy
            or now < self.cooldown_until
            or active_shards not in (1, 2)
        ):
            self.reset()
            return None

        read_valid = self.valid(read_p99)
        write_valid = self.valid(write_p99)

        high = (
            (read_valid and read_p99 > self.READ_HIGH)
            or
            (write_valid and write_p99 > self.WRITE_HIGH)
        )

        low = (
            read_valid
            and write_valid
            and read_p99 < self.READ_LOW
            and write_p99 < self.WRITE_LOW
        )

        capacity_available = (
            self.valid(self.single_shard_capacity)
            and self.single_shard_capacity > 0
            and self.valid(throughput)
            and throughput <= self.single_shard_capacity * 0.7
        )

        if active_shards == 1 and high:
            self.low_since = None

            if self.high_since is None:
                self.high_since = now

            if now - self.high_since >= self.UP_DURATION:
                return "scale_up"

        elif active_shards == 2 and low and capacity_available:
            self.high_since = None

            if self.low_since is None:
                self.low_since = now

            if now - self.low_since >= self.DOWN_DURATION:
                return "scale_down"

        else:
            self.reset()

        return None