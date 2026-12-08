"""Consistent-hash ring with virtual nodes (see ADR-005)."""

import bisect

from .xxh64 import xxh64

VNODES_PER_SHARD = 100


class Ring:
    def __init__(self, vnodes=VNODES_PER_SHARD):
        self.vnodes = vnodes
        self._points = []
        self._owners = []
        self._shards = set()

    def add(self, shard_id):
        if shard_id in self._shards:
            return

        self._shards.add(shard_id)

        for i in range(self.vnodes):
            point = xxh64(f"{shard_id}#{i}".encode())
            idx = bisect.bisect_left(self._points, point)
            self._points.insert(idx, point)
            self._owners.insert(idx, shard_id)

    def remove(self, shard_id):
        if shard_id not in self._shards:
            return

        remaining = [
            (point, owner)
            for point, owner in zip(self._points, self._owners)
            if owner != shard_id
        ]

        self._points = [point for point, owner in remaining]
        self._owners = [owner for point, owner in remaining]
        self._shards.remove(shard_id)

    def copy(self):
        result = Ring(vnodes=self.vnodes)
        result._points = self._points.copy()
        result._owners = self._owners.copy()
        result._shards = self._shards.copy()
        return result

    def shards(self):
        return sorted(self._shards)

    def lookup(self, key):
        """Return the shard id that owns `key` (bytes): first point clockwise, wrapping."""
        if not self._points:
            raise LookupError("ring has no shards")

        idx = bisect.bisect_left(self._points, xxh64(key))

        if idx == len(self._points):
            idx = 0

        return self._owners[idx]