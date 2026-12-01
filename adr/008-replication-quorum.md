# ADR-008: Values of R, W and N

## Decision

- N = 3: one leader and two followers per shard.
- W = 1: only the leader must acknowledge a write.
- R = 3: the coordinator reads from all three replicas.
- R + W > N: 3 + 1 > 3.

The coordinator compares record versions and returns
the newest value or deletion marker.

The leader persists each event to S3 before acknowledging
the write, as specified in ADR-010.

## Consequences

- Writes do not wait for followers.
- Followers may temporarily store outdated values.
- Reads return the latest completed write under normal
  operation, assuming correct versioning.
- Strict quorum reads fail if any replica is unavailable.
- Acknowledged events remain recoverable from S3 even
  if the leader's EC2 instance and local storage are destroyed.
- Automatic leader election is not implemented.
- All three replicas participate in every quorum read.
  Read requests are therefore not independently balanced
  across replicas.
