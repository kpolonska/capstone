import unittest

from kvapp.write_fence import WriteFence, WriteFenceError


class TestWriteFence(unittest.TestCase):

    def setUp(self):
        self.fence = WriteFence()

    def test_current_epoch_accepted(self):
        self.fence.validate(1)

    def test_invalid_epochs_rejected(self):
        for epoch in (None, "1", True, 0, 2):
            with self.subTest(epoch=epoch):
                with self.assertRaises(WriteFenceError):
                    self.fence.validate(epoch)

    def test_barrier_advances_epoch(self):
        epoch = self.fence.establish("migration-1", 1)

        self.assertEqual(epoch, 2)

        self.assertEqual(
            self.fence.status(),
            {
                "epoch": 2,
                "fenced": True,
                "migration_id": "migration-1",
            },
        )

    def test_old_epoch_rejected_during_barrier(self):
        self.fence.establish("migration-1", 1)

        with self.assertRaises(WriteFenceError):
            self.fence.validate(1)

    def test_new_epoch_rejected_during_barrier(self):
        self.fence.establish("migration-1", 1)

        with self.assertRaises(WriteFenceError):
            self.fence.validate(2)

    def test_new_epoch_accepted_after_release(self):
        self.fence.establish("migration-1", 1)
        self.fence.release("migration-1", 2)

        self.fence.validate(2)

        self.assertFalse(self.fence.status()["fenced"])

    def test_delayed_old_write_rejected_after_release(self):
        self.fence.establish("migration-1", 1)
        self.fence.release("migration-1", 2)

        with self.assertRaises(WriteFenceError):
            self.fence.validate(1)

    def test_duplicate_establish_is_idempotent(self):
        first = self.fence.establish("migration-1", 1)
        second = self.fence.establish("migration-1", 1)

        self.assertEqual(first, second)
        self.assertEqual(self.fence.epoch, 2)

    def test_overlapping_migrations_rejected(self):
        self.fence.establish("migration-1", 1)

        with self.assertRaises(WriteFenceError):
            self.fence.establish("migration-2", 2)

    def test_wrong_migration_cannot_release_barrier(self):
        self.fence.establish("migration-1", 1)

        with self.assertRaises(WriteFenceError):
            self.fence.release("migration-2", 2)

        self.assertTrue(self.fence.status()["fenced"])

    def test_wrong_epoch_cannot_release_barrier(self):
        self.fence.establish("migration-1", 1)

        with self.assertRaises(WriteFenceError):
            self.fence.release("migration-1", 1)

        self.assertTrue(self.fence.status()["fenced"])

    def test_stale_establish_rejected_after_release(self):
        self.fence.establish("migration-1", 1)
        self.fence.release("migration-1", 2)

        with self.assertRaises(WriteFenceError):
            self.fence.establish("migration-1", 1)

    def test_consecutive_migrations(self):
        self.fence.establish("migration-1", 1)
        self.fence.release("migration-1", 2)

        self.fence.establish("migration-2", 2)
        self.fence.release("migration-2", 3)

        self.fence.validate(3)

        for epoch in (1, 2):
            with self.assertRaises(WriteFenceError):
                self.fence.validate(epoch)


if __name__ == "__main__":
    unittest.main()
