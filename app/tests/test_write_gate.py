import threading
import time
import unittest

from kvapp.write_gate import WriteGate


class TestWriteGate(unittest.TestCase):
    def setUp(self):
        self.gate = WriteGate()

    def wait_until(self, predicate, timeout=2.0):
        deadline = time.monotonic() + timeout

        while time.monotonic() < deadline:
            if predicate():
                return

            time.sleep(0.005)

        self.fail("Condition was not reached")

    def test_normal_write(self):
        self.assertTrue(self.gate.begin_write())

        self.assertEqual(
            self.gate.status()["active_writes"], 1
        )

        self.gate.end_write()

        self.assertEqual(
            self.gate.status()["active_writes"], 0
        )

    def test_freeze_without_active_writes(self):
        self.assertTrue(self.gate.freeze())

        self.assertTrue(
            self.gate.status()["frozen"]
        )

        self.gate.resume()

        self.assertFalse(
            self.gate.status()["frozen"]
        )

    def test_freeze_drains_active_writes(self):
        self.assertTrue(self.gate.begin_write())

        results = []

        worker = threading.Thread(
            target=lambda: results.append(
                self.gate.freeze()
            )
        )

        worker.start()

        self.wait_until(
            lambda: self.gate.status()["frozen"]
        )

        self.assertTrue(worker.is_alive())

        self.gate.end_write()

        worker.join(timeout=3)

        self.assertFalse(worker.is_alive())
        self.assertEqual(results, [True])

        self.assertEqual(
            self.gate.status()["active_writes"], 0
        )

        self.gate.resume()

    def test_new_write_waits_until_resume(self):
        self.assertTrue(self.gate.freeze())

        results = []

        def writer():
            admitted = self.gate.begin_write()
            results.append(admitted)

            if admitted:
                self.gate.end_write()

        worker = threading.Thread(target=writer)
        worker.start()

        self.wait_until(
            lambda: self.gate.status()["waiting_writes"] == 1
        )

        self.assertEqual(results, [])

        self.assertEqual(
            self.gate.status()["active_writes"], 0
        )

        self.gate.resume()

        worker.join(timeout=3)

        self.assertFalse(worker.is_alive())
        self.assertEqual(results, [True])

        self.assertEqual(
            self.gate.status()["waiting_writes"], 0
        )

    def test_freeze_timeout_resumes_writes(self):
        self.assertTrue(self.gate.begin_write())

        self.assertFalse(
            self.gate.freeze(timeout=0.1)
        )

        self.assertFalse(
            self.gate.status()["frozen"]
        )

        self.assertEqual(
            self.gate.status()["active_writes"], 1
        )

        self.assertTrue(self.gate.begin_write())

        self.gate.end_write()
        self.gate.end_write()

    def test_waiting_write_timeout(self):
        self.assertTrue(self.gate.freeze())

        self.assertFalse(
            self.gate.begin_write(timeout=0.1)
        )

        self.assertEqual(
            self.gate.status()["waiting_writes"], 0
        )

        self.assertEqual(
            self.gate.status()["active_writes"], 0
        )

        self.gate.resume()

    def test_queue_limit(self):
        gate = WriteGate(max_waiting=1)

        self.assertTrue(gate.freeze())

        results = []

        def writer():
            admitted = gate.begin_write()
            results.append(admitted)

            if admitted:
                gate.end_write()

        worker = threading.Thread(target=writer)
        worker.start()

        self.wait_until(
            lambda: gate.status()["waiting_writes"] == 1
        )

        self.assertFalse(gate.begin_write())

        self.assertEqual(
            gate.status()["waiting_writes"], 1
        )

        gate.resume()

        worker.join(timeout=3)

        self.assertFalse(worker.is_alive())
        self.assertEqual(results, [True])

    def test_remaining_freeze_budget(self):
        self.assertTrue(self.gate.freeze())

        initial = self.gate.remaining()

        self.assertGreater(initial, 0)
        self.assertLessEqual(initial, 60.0)

        time.sleep(0.05)

        later = self.gate.remaining()

        self.assertLess(later, initial)

        duration = self.gate.resume()

        self.assertGreaterEqual(duration, 0.05)
        self.assertEqual(self.gate.remaining(), 0.0)

    def test_overlapping_freezes_rejected(self):
        self.assertTrue(self.gate.freeze())

        with self.assertRaises(RuntimeError):
            self.gate.freeze()

        self.gate.resume()

    def test_unbalanced_end_write_rejected(self):
        with self.assertRaises(RuntimeError):
            self.gate.end_write()


if __name__ == "__main__":
    unittest.main()