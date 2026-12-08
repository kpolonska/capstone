"""Durable coordinator topology and migration state."""


class ClusterState:
    def __init__(self, store, initial_shards):
        self.store = store
        self.failed = False

        saved = store.load()

        if saved is None:
            saved = {
                "active_shards": sorted(initial_shards),
                "tables": ["demo", "mcp-agent", "smoke", "usertable"],
                "write_epochs": {
                    shard: 1 for shard in initial_shards
                },
                "migration_pending": False,
            }

            store.save(saved)

        self.data = saved
        self.interrupted = saved["migration_pending"]

        if self.data["active_shards"] not in (
            ["a"],
            ["a", "b"],
        ):
            raise RuntimeError("Invalid persisted topology")

    @property
    def recovery_required(self):
        return (
            self.failed
            or self.interrupted
        )

    def save(
        self,
        active_shards,
        tables,
        write_epochs,
        migration_pending,
    ):
        if self.failed:
            raise RuntimeError(
                "Cluster metadata requires recovery"
            )

        data = {
            "active_shards": sorted(active_shards),
            "tables": sorted(tables),
            "write_epochs": dict(write_epochs),
            "migration_pending": migration_pending,
        }

        try:
            self.store.save(data)

        except Exception:
            self.failed = True
            raise

        self.data = data