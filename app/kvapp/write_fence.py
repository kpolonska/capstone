"""Shard-side write fencing for safe migration."""


class WriteFenceError(RuntimeError):
    pass


class WriteFence:
    """Manage persistent write epochs and migration barriers.

    All operations must execute under the owning shard's lock.
    """

    def __init__(self, epoch=1, store=None):
        if type(epoch) is not int or epoch < 1:
            raise ValueError("Invalid initial epoch")

        self.store = store
        self.epoch = epoch
        self.barrier = None
        self.failed = False

        if self.store is not None:
            saved = self.store.load()

            if saved is None:
                self._persist(epoch, None)

            else:
                saved_epoch = saved["epoch"]
                saved_barrier = saved["migration_id"]

                if type(saved_epoch) is not int or saved_epoch < 1:
                    raise ValueError("Invalid persisted epoch")

                if saved_barrier is not None and (
                    not isinstance(saved_barrier, str)
                    or not saved_barrier
                ):
                    raise ValueError("Invalid persisted barrier")

                self.epoch = saved_epoch
                self.barrier = saved_barrier

    def _ensure_ready(self):
        if self.failed:
            raise WriteFenceError(
                "Fence metadata requires recovery"
            )

    def _persist(self, epoch, barrier):
        self._ensure_ready()

        if self.store is not None:
            try:
                self.store.save({
                    "epoch": epoch,
                    "migration_id": barrier,
                })

            except Exception as exc:
                self.failed = True

                raise WriteFenceError(
                    "Could not persist fence metadata"
                ) from exc

        self.epoch = epoch
        self.barrier = barrier

    def validate(self, epoch):
        self._ensure_ready()

        if type(epoch) is not int:
            raise WriteFenceError("Invalid write epoch")

        if epoch != self.epoch:
            raise WriteFenceError("Write epoch mismatch")

        if self.barrier is not None:
            raise WriteFenceError("Writes are fenced")

    def establish(self, migration_id, expected_epoch):
        self._ensure_ready()

        if not isinstance(migration_id, str) or not migration_id:
            raise ValueError("Invalid migration ID")

        if type(expected_epoch) is not int:
            raise ValueError("Invalid expected epoch")

        if self.barrier == migration_id:
            if expected_epoch != self.epoch - 1:
                raise WriteFenceError("Write epoch mismatch")

            return self.epoch

        if self.barrier is not None:
            raise WriteFenceError(
                "Another migration owns the barrier"
            )

        if expected_epoch != self.epoch:
            raise WriteFenceError("Write epoch mismatch")

        self._persist(
            self.epoch + 1,
            migration_id,
        )

        return self.epoch

    def release(self, migration_id, epoch):
        self._ensure_ready()

        if self.barrier is None:
            raise WriteFenceError("No active barrier")

        if self.barrier != migration_id:
            raise WriteFenceError("Migration ID mismatch")

        if type(epoch) is not int or epoch != self.epoch:
            raise WriteFenceError("Write epoch mismatch")

        self._persist(self.epoch, None)

        return self.epoch

    def status(self):
        return {
            "epoch": self.epoch,
            "fenced": self.barrier is not None or self.failed,
            "migration_id": self.barrier,
        }