"""Coordinate write admission and temporary migration freezes."""

import threading
import time


MAX_FREEZE_SECONDS = 60.0
WRITE_WAIT_TIMEOUT = 65.0
MAX_WAITING_WRITES = 100


class WriteGate:
    def __init__(self, max_waiting=MAX_WAITING_WRITES):
        if max_waiting < 0:
            raise ValueError("Invalid queue limit")

        self.condition = threading.Condition()
        self.max_waiting = max_waiting

        self.frozen = False
        self.active_writes = 0
        self.waiting_writes = 0
        self.freeze_started = None

    def begin_write(self, timeout=WRITE_WAIT_TIMEOUT):
        """Wait for permission to start a write."""
        deadline = time.monotonic() + timeout

        with self.condition:
            if not self.frozen:
                self.active_writes += 1
                return True

            if self.waiting_writes >= self.max_waiting:
                return False

            self.waiting_writes += 1

            try:
                while self.frozen:
                    remaining = deadline - time.monotonic()

                    if remaining <= 0:
                        return False

                    self.condition.wait(remaining)

                self.active_writes += 1
                return True

            finally:
                self.waiting_writes -= 1

    def end_write(self):
        """Mark an active write as completed."""
        with self.condition:
            if self.active_writes <= 0:
                raise RuntimeError("No active write to complete")

            self.active_writes -= 1

            if self.active_writes == 0:
                self.condition.notify_all()

    def freeze(self, timeout=MAX_FREEZE_SECONDS):
        """Pause new writes and drain existing writes."""
        with self.condition:
            if self.frozen:
                raise RuntimeError("Writes are already frozen")

            self.frozen = True
            self.freeze_started = time.monotonic()

            deadline = self.freeze_started + timeout

            while self.active_writes > 0:
                remaining = deadline - time.monotonic()

                if remaining <= 0:
                    self._resume_locked()
                    return False

                self.condition.wait(remaining)

            if time.monotonic() >= deadline:
                self._resume_locked()
                return False

            return True

    def remaining(self, limit=MAX_FREEZE_SECONDS):
        """Return the remaining final synchronization budget."""
        with self.condition:
            if not self.frozen:
                return 0.0

            elapsed = time.monotonic() - self.freeze_started

            return max(0.0, limit - elapsed)

    def _resume_locked(self):
        if not self.frozen:
            return 0.0

        duration = time.monotonic() - self.freeze_started

        self.frozen = False
        self.freeze_started = None

        self.condition.notify_all()

        return duration

    def resume(self):
        """Resume queued writes and return the freeze duration."""
        with self.condition:
            return self._resume_locked()

    def status(self):
        """Return a consistent view of the write gate."""
        with self.condition:
            return {
                "frozen": self.frozen,
                "active_writes": self.active_writes,
                "waiting_writes": self.waiting_writes,
                "max_waiting": self.max_waiting,
            }