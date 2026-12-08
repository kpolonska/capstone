"""Coordinate write barriers across migration source shards."""

import json
import time
import urllib.request
import uuid

from .migration import MigrationError


class MigrationFence:

    def __init__(self, migration, write_epochs, lock):
        self.migration = migration
        self.write_epochs = write_epochs
        self.lock = lock

        self.migration_id = uuid.uuid4().hex
        self.attempted = {}
        self.established = {}
        self.released = set()

    def _request(self, shard_id, path, payload, deadline):
        remaining = deadline - time.monotonic()

        if remaining <= 0:
            raise MigrationError("Barrier deadline exceeded")

        leader = self.migration._leader(shard_id)

        request = urllib.request.Request(
            leader["url"].rstrip("/") + path,
            data=(
                json.dumps(payload).encode("utf-8")
                if payload is not None
                else None
            ),
            method="POST" if payload is not None else "GET",
            headers={"Content-Type": "application/json"},
        )

        try:
            with urllib.request.urlopen(
                request,
                timeout=remaining,
            ) as response:
                return json.load(response)

        except (OSError, ValueError) as exc:
            raise MigrationError(
                f"Barrier request failed on {shard_id}: {exc}"
            ) from exc

    def establish(self, deadline):
        """Fence all active source leaders."""

        for shard_id in self.migration.active_ring.shards():
            with self.lock:
                epoch = self.write_epochs.get(shard_id)

            if type(epoch) is not int or epoch < 1:
                raise MigrationError(
                    f"Missing write epoch for {shard_id}"
                )

            # Record the attempt before sending the request.
            # A timeout does not prove that it failed remotely.
            self.attempted[shard_id] = epoch

            result = self._request(
                shard_id,
                "/migration/fence/establish",
                {
                    "migration_id": self.migration_id,
                    "expected_epoch": epoch,
                },
                deadline,
            )

            if (
                result.get("epoch") != epoch + 1
                or result.get("fenced") is not True
                or result.get("migration_id") != self.migration_id
            ):
                raise MigrationError(
                    f"Invalid barrier confirmation from {shard_id}"
                )

            self.established[shard_id] = epoch + 1

            with self.lock:
                if self.write_epochs.get(shard_id) != epoch:
                    raise MigrationError(
                        "Coordinator epoch invalidated during barrier establishment"
                    )

                self.write_epochs[shard_id] = epoch + 1

    def release(self, deadline):
        """Release confirmed barriers."""

        for shard_id, epoch in self.established.items():
            if shard_id in self.released:
                continue

            result = self._request(
                shard_id,
                "/migration/fence/release",
                {
                    "migration_id": self.migration_id,
                    "epoch": epoch,
                },
                deadline,
            )

            if (
                result.get("epoch") != epoch
                or result.get("fenced") is not False
                or result.get("migration_id") is not None
            ):
                raise MigrationError(
                    f"Invalid release confirmation from {shard_id}"
                )

            self.released.add(shard_id)

    def status(self):
        return {
            "migration_id": self.migration_id,
            "attempted": dict(self.attempted),
            "established": dict(self.established),
            "released": sorted(self.released),
            "unconfirmed": sorted(
                set(self.attempted) - set(self.established)
            ),
            "unreleased": sorted(
                set(self.established) - self.released
            ),
        }

    def resolved(self):
        return (
            set(self.attempted) == set(self.established)
            and set(self.established) == self.released
        )
