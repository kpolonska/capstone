import threading
import time
import unittest

from concurrent.futures import ThreadPoolExecutor

from kvapp.migration import MigrationError
from kvapp.migration_controller import MigrationController
from kvapp.ring import Ring
from kvapp.write_gate import WriteGate


class FakeMigration:

    def __init__(self, active_ring, candidate_ring, shards):
        self.active_ring = active_ring
        self.candidate_ring = candidate_ring
        self.shards = shards

        self.calls = []

        self.copy_error = False
        self.sync_error = False
        self.verify_error = False
        self.final_verify_error = False

        self.verify_count = 0

        self.copy_started = threading.Event()
        self.sync_started = threading.Event()

        self.copy_release = threading.Event()
        self.sync_release = threading.Event()

        self.copy_release.set()
        self.sync_release.set()

    def copy_records(self):
        self.calls.append("copy")
        self.copy_started.set()

        if not self.copy_release.wait(timeout=5):
            raise MigrationError("Test copy timed out")

        if self.copy_error:
            raise MigrationError("Initial copy failed")

        return 10

    def verify(self, timeout=60, interval=0.5):
        self.calls.append("verify")
        self.verify_count += 1

        if self.verify_count == 1 and self.verify_error:
            raise MigrationError(
                "Initial verification failed"
            )

        if self.verify_count == 2 and self.final_verify_error:
            raise MigrationError(
                "Final verification failed"
            )

        return True

    def final_sync(self):
        self.calls.append("sync")
        self.sync_started.set()

        if not self.sync_release.wait(timeout=5):
            raise MigrationError("Test sync timed out")

        if self.sync_error:
            raise MigrationError(
                "Final synchronization failed"
            )

        return 3


class FakeFence:

    def __init__(self, migration, epochs, lock):
        self.migration = migration
        self.epochs = epochs
        self.lock = lock

        self.established = False
        self.released = False
        self.establish_error = False
        self.release_error = False

    def establish(self, deadline):
        self.migration.calls.append("fence")

        self.established = True

        if self.establish_error:
            raise MigrationError(
                "Uncertain barrier establishment"
            )

        with self.lock:
            for shard_id in self.migration.active_ring.shards():
                self.epochs[shard_id] += 1

    def release(self, deadline):
        self.migration.calls.append("release")

        if self.release_error:
            raise MigrationError(
                "Uncertain barrier release"
            )

        if self.establish_error:
            raise MigrationError(
                "Cannot confirm barrier state"
            )

        self.released = True

    def resolved(self):
        return not self.established or self.released


class TestMigrationController(unittest.TestCase):

    def setUp(self):
        self.ring = Ring()
        self.ring.add("a")

        self.candidate = self.ring.copy()
        self.candidate.add("b")

        self.shards = {}

        for shard_id in ("a", "b"):
            self.shards[shard_id] = {}

            for index in range(3):
                self.shards[shard_id][str(index)] = {
                    "role": (
                        "leader" if index == 0 else "follower"
                    ),
                    "url": (
                        f"http://{shard_id}-{index}:8081"
                    ),
                }

        self.lock = threading.Lock()
        self.gate = WriteGate()
        self.epochs = {"a": 1, "b": 1}

        self.fake = None
        self.fake_fence = None
        self.options = {}
        self.fence_options = {}

        self.executor = ThreadPoolExecutor(max_workers=4)

        self.controller = MigrationController(
            ring=self.ring,
            shards=self.shards,
            lock=self.lock,
            write_gate=self.gate,
            freeze_limit=0.3,
            migration_factory=self.make_migration,
            write_epochs=self.epochs,
            fence_factory=self.make_fence,
        )

    def tearDown(self):
        if self.fake is not None:
            self.fake.copy_release.set()
            self.fake.sync_release.set()

        self.gate.resume()

        self.executor.shutdown(wait=True)

        if self.controller.worker is not None:
            self.controller.worker.join(timeout=5)

    def make_migration(
        self,
        active_ring,
        candidate_ring,
        shards,
    ):
        self.fake = FakeMigration(
            active_ring,
            candidate_ring,
            shards,
        )

        for name, value in self.options.items():
            if name == "block_copy":
                if value:
                    self.fake.copy_release.clear()

            elif name == "block_sync":
                if value:
                    self.fake.sync_release.clear()

            else:
                setattr(self.fake, name, value)

        return self.fake

    def make_fence(self, migration, epochs, lock):
        self.fake_fence = FakeFence(
            migration,
            epochs,
            lock,
        )

        for name, value in self.fence_options.items():
            setattr(self.fake_fence, name, value)

        return self.fake_fence

    def wait_until(self, predicate, timeout=2):
        deadline = time.monotonic() + timeout

        while time.monotonic() < deadline:
            if predicate():
                return

            time.sleep(0.005)

        self.fail("Expected condition was not reached")

    def test_successful_scale_up(self):
        result = self.controller.run(self.candidate)

        self.assertEqual(result["state"], "completed")
        self.assertEqual(self.ring.shards(), ["a", "b"])
        self.assertEqual(result["moved_records"], 10)
        self.assertEqual(result["synchronized_events"], 3)

        self.assertEqual(
            self.fake.calls,
            [
                "copy",
                "verify",
                "fence",
                "sync",
                "verify",
                "release",
            ],
        )

        self.assertEqual(self.epochs, {"a": 2, "b": 1})
        self.assertFalse(self.gate.status()["frozen"])
        self.assertFalse(result["recovery_required"])
        self.assertLess(result["freeze_duration"], 0.3)

    def test_successful_scale_down(self):
        self.ring.add("b")

        candidate = self.ring.copy()
        candidate.remove("b")

        result = self.controller.run(candidate)

        self.assertEqual(result["state"], "completed")
        self.assertEqual(self.ring.shards(), ["a"])
        self.assertEqual(self.epochs, {"a": 2, "b": 2})
        self.assertFalse(self.gate.status()["frozen"])

    def test_initial_copy_failure(self):
        self.options["copy_error"] = True

        result = self.controller.run(self.candidate)

        self.assertEqual(result["state"], "aborted")
        self.assertEqual(self.ring.shards(), ["a"])
        self.assertFalse(self.gate.status()["frozen"])
        self.assertEqual(result["freeze_duration"], 0.0)
        self.assertTrue(result["recovery_required"])
        self.assertEqual(self.fake.calls, ["copy"])
        self.assertEqual(self.epochs["a"], 1)

    def test_initial_verification_failure(self):
        self.options["verify_error"] = True

        result = self.controller.run(self.candidate)

        self.assertEqual(result["state"], "aborted")
        self.assertEqual(self.ring.shards(), ["a"])
        self.assertFalse(self.gate.status()["frozen"])

        self.assertEqual(
            self.fake.calls,
            ["copy", "verify"],
        )

    def test_final_sync_failure(self):
        self.options["sync_error"] = True

        result = self.controller.run(self.candidate)

        self.assertEqual(result["state"], "aborted")
        self.assertEqual(self.ring.shards(), ["a"])
        self.assertFalse(self.gate.status()["frozen"])
        self.assertTrue(result["recovery_required"])
        self.assertTrue(self.fake_fence.resolved())
        self.assertEqual(self.epochs["a"], 2)

    def test_final_verification_failure(self):
        self.options["final_verify_error"] = True

        result = self.controller.run(self.candidate)

        self.assertEqual(result["state"], "aborted")
        self.assertEqual(self.ring.shards(), ["a"])
        self.assertFalse(self.gate.status()["frozen"])

        self.assertEqual(
            self.fake.calls,
            [
                "copy",
                "verify",
                "fence",
                "sync",
                "verify",
                "release",
            ],
        )

    def test_active_writes_fail_to_drain(self):
        self.assertTrue(self.gate.begin_write())

        try:
            result = self.controller.run(self.candidate)

            self.assertEqual(result["state"], "aborted")
            self.assertEqual(self.ring.shards(), ["a"])
            self.assertFalse(self.gate.status()["frozen"])

            self.assertNotIn("sync", self.fake.calls)
            self.assertNotIn("fence", self.fake.calls)

        finally:
            self.gate.end_write()

    def test_slow_worker_cannot_activate_ring(self):
        self.options["block_sync"] = True

        result = self.controller.run(self.candidate)

        self.assertEqual(result["state"], "aborted")
        self.assertEqual(self.ring.shards(), ["a"])
        self.assertFalse(self.gate.status()["frozen"])
        self.assertTrue(result["worker_running"])
        self.assertTrue(result["recovery_required"])
        self.assertLess(result["freeze_duration"], 0.5)

        # Admission resumes, but affected writes cannot
        # be forwarded without a valid epoch.
        self.assertIsNone(self.epochs["a"])

        self.assertTrue(self.gate.begin_write())
        self.gate.end_write()

        self.fake.sync_release.set()

        self.controller.worker.join(timeout=2)

        self.assertFalse(
            self.controller.worker.is_alive()
        )

        self.assertEqual(self.ring.shards(), ["a"])

        self.assertEqual(
            self.controller.status()["state"],
            "aborted",
        )

    def test_overlapping_migrations_are_rejected(self):
        self.options["block_copy"] = True

        future = self.executor.submit(
            self.controller.run,
            self.candidate,
        )

        self.wait_until(
            lambda: (
                self.fake is not None
                and self.fake.copy_started.is_set()
            )
        )

        with self.assertRaises(MigrationError):
            self.controller.run(self.candidate)

        self.fake.copy_release.set()

        result = future.result(timeout=5)

        self.assertEqual(result["state"], "completed")

    def test_retry_rejected_until_recovery(self):
        self.options["sync_error"] = True

        result = self.controller.run(self.candidate)

        self.assertEqual(result["state"], "aborted")
        self.assertTrue(result["recovery_required"])

        with self.assertRaises(MigrationError):
            self.controller.run(self.candidate)

        self.assertEqual(self.ring.shards(), ["a"])

    def test_writes_continue_during_initial_copy(self):
        self.options["block_copy"] = True

        future = self.executor.submit(
            self.controller.run,
            self.candidate,
        )

        self.wait_until(
            lambda: (
                self.fake is not None
                and self.fake.copy_started.is_set()
            )
        )

        self.assertFalse(self.gate.status()["frozen"])
        self.assertTrue(self.gate.begin_write())

        self.gate.end_write()

        self.fake.copy_release.set()

        result = future.result(timeout=5)

        self.assertEqual(result["state"], "completed")

    def test_replica_registration_change_prevents_activation(self):
        self.options["block_sync"] = True

        future = self.executor.submit(
            self.controller.run,
            self.candidate,
        )

        self.wait_until(
            lambda: (
                self.fake is not None
                and self.fake.sync_started.is_set()
            )
        )

        with self.lock:
            self.shards["b"]["0"]["url"] = (
                "http://replacement:8081"
            )

        self.fake.sync_release.set()

        result = future.result(timeout=5)

        self.assertEqual(result["state"], "aborted")
        self.assertEqual(self.ring.shards(), ["a"])
        self.assertFalse(self.gate.status()["frozen"])

    def test_barrier_establishment_failure(self):
        self.fence_options["establish_error"] = True

        result = self.controller.run(self.candidate)

        self.assertEqual(result["state"], "aborted")
        self.assertEqual(self.ring.shards(), ["a"])
        self.assertTrue(result["recovery_required"])
        self.assertFalse(self.gate.status()["frozen"])
        self.assertNotIn("sync", self.fake.calls)
        self.assertIsNone(self.epochs["a"])

    def test_barrier_release_failure(self):
        self.fence_options["release_error"] = True

        result = self.controller.run(self.candidate)

        self.assertEqual(result["state"], "aborted")
        self.assertEqual(self.ring.shards(), ["a"])
        self.assertTrue(result["recovery_required"])
        self.assertFalse(self.gate.status()["frozen"])
        self.assertIsNone(self.epochs["a"])

    def test_successful_migration_releases_barriers(self):
        result = self.controller.run(self.candidate)

        self.assertEqual(result["state"], "completed")
        self.assertTrue(self.fake_fence.resolved())
        self.assertTrue(self.fake_fence.released)

    def test_consecutive_successful_migrations(self):
        first = self.controller.run(self.candidate)

        self.assertEqual(first["state"], "completed")
        self.assertEqual(self.epochs, {"a": 2, "b": 1})

        candidate = self.ring.copy()
        candidate.remove("b")

        second = self.controller.run(candidate)

        self.assertEqual(second["state"], "completed")
        self.assertEqual(self.epochs, {"a": 3, "b": 2})
        self.assertEqual(self.ring.shards(), ["a"])


if __name__ == "__main__":
    unittest.main()
