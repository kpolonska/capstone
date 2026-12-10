"""Coordinate two-stage shard migration and ring activation."""

import threading
import time

from concurrent.futures import Future, TimeoutError

from .migration import Migration, MigrationError
from .migration_fence import MigrationFence
from .write_gate import MAX_FREEZE_SECONDS


class MigrationController:
    def __init__(
        self,
        ring,
        shards,
        lock,
        write_gate,
        freeze_limit=MAX_FREEZE_SECONDS,
        migration_factory=Migration,
        write_epochs=None,
        fence_factory=MigrationFence,
        cluster_state=None,
        tables=None,
    ):
        if not 0 < freeze_limit <= MAX_FREEZE_SECONDS:
            raise ValueError("Invalid freeze limit")

        if write_epochs is None:
            raise ValueError("Shared write epochs are required")

        self.ring = ring
        self.shards = shards
        self.lock = lock
        self.write_gate = write_gate
        self.freeze_limit = freeze_limit
        self.migration_factory = migration_factory
        self.write_epochs = write_epochs
        self.fence_factory = fence_factory
        self.cluster_state = cluster_state
        self.tables = tables

        self.operation_lock = threading.Lock()
        self.state_lock = threading.Lock()

        self.worker = None
        self.fence = None
        self.recovery_required = (
            cluster_state.recovery_required
            if cluster_state is not None
            else False
        )

        self.state = "idle"
        self.last_error = None
        self.freeze_duration = 0.0
        self.moved_records = 0
        self.synchronized_events = 0

    def _set_state(self, state):
        with self.state_lock:
            self.state = state

    def status(self):
        with self.state_lock:
            return {
                "state": self.state,
                "last_error": self.last_error,
                "freeze_duration": self.freeze_duration,
                "moved_records": self.moved_records,
                "synchronized_events": self.synchronized_events,
                "recovery_required": self.recovery_required,
                "worker_running": (
                    self.worker is not None
                    and self.worker.is_alive()
                ),
            }

    def _prepare(self, candidate_ring):
        with self.lock:
            active_ring = self.ring.copy()

            shards = {
                shard_id: {
                    replica_id: dict(replica)
                    for replica_id, replica in replicas.items()
                }
                for shard_id, replicas in self.shards.items()
            }

        return self.migration_factory(
            active_ring,
            candidate_ring,
            shards,
        )

    def _remaining(self):
        return self.write_gate.remaining(
            self.freeze_limit
        )

    def _check_deadline(self):
        remaining = self._remaining()

        if remaining <= 0:
            raise MigrationError(
                "Write freeze deadline exceeded"
            )

        return remaining

    def _deadline(self):
        return time.monotonic() + self._check_deadline()

    def _final_worker(self, migration, future):
        """
        Establish barriers, synchronize records, verify
        replicas and release confirmed barriers.

        This worker cannot activate the ring or resume
        coordinator write admission.
        """
        error = None
        events = 0

        try:
            self._check_deadline()

            self.fence.establish(self._deadline())

            self._check_deadline()

            events = migration.final_sync()

            remaining = self._check_deadline()

            if not migration.verify(
                timeout=remaining,
                interval=0.05,
            ):
                raise MigrationError(
                    "Final replica verification failed"
                )

            self._check_deadline()

        except Exception as exc:
            error = exc

        # Attempt to release confirmed barriers even when
        # final synchronization or verification has failed.
        try:
            self.fence.release(self._deadline())

            if not self.fence.resolved():
                raise MigrationError(
                    "Unresolved migration barriers"
                )

        except Exception as exc:
            if error is None:
                error = exc
            else:
                error = MigrationError(
                    f"{error}; barrier cleanup failed: {exc}"
                )

        if error is not None:
            future.set_exception(error)
        else:
            future.set_result(events)

    def _activate(self, migration):
        """
        Activate the candidate ring under the coordinator lock.

        Coordinator writes must remain frozen.
        """
        remaining = self._check_deadline()

        if not self.lock.acquire(timeout=remaining):
            raise MigrationError(
                "Could not acquire ring activation lock"
            )

        try:
            self._check_deadline()

            if not self.fence.resolved():
                raise MigrationError(
                    "Cannot activate with unresolved barriers"
                )

            if (
                self.ring.shards()
                != migration.active_ring.shards()
            ):
                raise MigrationError(
                    "Active ring changed during migration"
                )

            relevant_shards = (
                set(migration.active_ring.shards())
                | set(migration.candidate_ring.shards())
            )

            for shard_id in relevant_shards:
                if (
                    self.shards.get(shard_id)
                    != migration.shards.get(shard_id)
                ):
                    raise MigrationError(
                        "Replica registration changed "
                        "during migration"
                    )

            current = set(self.ring.shards())
            candidate = set(
                migration.candidate_ring.shards()
            )

            self._check_deadline()

            if self.cluster_state is not None:
                self.cluster_state.save(
                    candidate,
                    self.tables,
                    self.write_epochs,
                    False,
                    replicas={
                        shard_id: self.shards[shard_id]
                        for shard_id in candidate
                    },
                )

            for shard_id in sorted(candidate - current):
                self.ring.add(shard_id)

            for shard_id in sorted(current - candidate):
                self.ring.remove(shard_id)

                if self.cluster_state is not None:
                    self.shards.pop(shard_id, None)

        finally:
            self.lock.release()

    def run(self, candidate_ring):
        """
        Perform a complete migration attempt.

        Only one migration may execute at a time.
        """
        if not self.operation_lock.acquire(blocking=False):
            raise MigrationError(
                "Another migration is already running"
            )

        frozen = False
        copy_started = False

        try:
            if (
                self.worker is not None
                and self.worker.is_alive()
            ):
                raise MigrationError(
                    "Previous migration worker is still running"
                )

            if self.recovery_required or (
                self.cluster_state is not None
                and self.cluster_state.recovery_required
            ):
                raise MigrationError(
                    "Previous migration requires recovery"
                )

            with self.state_lock:
                self.last_error = None
                self.freeze_duration = 0.0
                self.moved_records = 0
                self.synchronized_events = 0

            self.fence = None

            try:
                migration = self._prepare(
                    candidate_ring.copy()
                )

                self.fence = self.fence_factory(
                    migration,
                    self.write_epochs,
                    self.lock,
                )

                self._set_state("copying")

                copy_started = True

                if self.cluster_state is not None:
                    with self.lock:
                        self.cluster_state.save(
                            self.ring.shards(),
                            self.tables,
                            self.write_epochs,
                            True,
                        )

                moved = migration.copy_records()

                with self.state_lock:
                    self.moved_records = moved

                self._set_state("verifying")

                if not migration.verify():
                    raise MigrationError(
                        "Initial replica verification failed"
                    )

                self._set_state("freezing")

                freeze_attempt = time.monotonic()

                if not self.write_gate.freeze(
                    timeout=self.freeze_limit
                ):
                    with self.state_lock:
                        self.freeze_duration = (
                            time.monotonic() - freeze_attempt
                        )

                    raise MigrationError(
                        "Active writes did not drain "
                        "within the freeze deadline"
                    )

                frozen = True

                self._set_state("synchronizing")

                future = Future()

                self.worker = threading.Thread(
                    target=self._final_worker,
                    args=(migration, future),
                    daemon=True,
                    name="migration-final-sync",
                )

                self.worker.start()

                try:
                    events = future.result(
                        timeout=self._check_deadline()
                    )

                except TimeoutError as exc:
                    raise MigrationError(
                        "Final synchronization exceeded "
                        "the freeze deadline"
                    ) from exc

                self._check_deadline()

                with self.state_lock:
                    self.synchronized_events = events

                self._set_state("activating")

                self._activate(migration)

                duration = self.write_gate.resume()
                frozen = False

                with self.state_lock:
                    self.freeze_duration = duration
                    self.state = "completed"

                return self.status()

            except Exception as exc:
                if frozen:
                    # If remote barrier state is uncertain,
                    # invalidate source epochs before allowing
                    # new coordinator requests.
                    unresolved = (
                        self.worker is not None
                        and self.worker.is_alive()
                    ) or (
                        self.fence is not None
                        and not self.fence.resolved()
                    )

                    if unresolved:
                        with self.lock:
                            for shard_id in migration.active_ring.shards():
                                self.write_epochs[shard_id] = None

                    if self.cluster_state is not None:
                        self.cluster_state.interrupted = True

                    duration = self.write_gate.resume()
                    frozen = False

                    with self.state_lock:
                        self.freeze_duration = duration

                with self.state_lock:
                    self.state = "aborted"
                    self.last_error = str(exc)

                    if copy_started:
                        self.recovery_required = True

                        if self.cluster_state is not None:
                            self.cluster_state.interrupted = True

                return self.status()

        finally:
            if frozen:
                self.write_gate.resume()

            self.operation_lock.release()
