# ADR-008: Values of R, W and N

## Decision

- N = 3: one leader and two followers per shard.
- W = 1: only the leader must acknowledge a write.
- R = 3: the coordinator reads from all three replicas.
- R + W > N: 3 + 1 > 3.

The coordinator compares record versions and returns
the newest value.

## Consequences

- Writes do not wait for followers.
- Followers may temporarily store outdated values.
- Read return the latest completed write, assuming correct versioning.
- Strict quorum reads fail if any replica is unavailable.
- Acknowledged writes may be lost if the leader's
  persistent storage is destroyed before replication.
