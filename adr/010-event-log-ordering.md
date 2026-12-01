# ADR-010: Event log structure

The coordinator must be able to identify the newest
version of a record during quorum reads.

## Decision

- Store the event log in a dedicated Amazon S3 bucket.
- Maintain a separate object prefix for each logical shard.
- Store each event as an individual JSON object.
- Include the sequence number, operation type, key,
  and value where applicable.
- Assign monotonically increasing sequence numbers
  independently within each logical shard.
- Serialize concurrent writes on the leader.
- Persist events to S3 before acknowledging writes.
- Prevent existing event objects from being overwritten.
- Restore the leader's state and sequence number from
  the event log before accepting new writes.
- Apply events in sequence order on followers.
- Retain versioned deletion markers to prevent deleted
  records from being returned by outdated replicas.

## Alternatives rejected

- Local JSONL files: event logs may be lost if EC2
  instances and their storage are destroyed.
- SQLite: requires persistent local storage.
- Kafka: introduces additional infrastructure
  and operational complexity.
- Timestamp-based ordering: depends on synchronized
  system clocks.

## Consequences

- Event logs survive EC2 instance replacement.
- Acknowledged writes remain recoverable even if the
  leader fails before followers receive the events.
- Sequence numbers provide deterministic event ordering.
- Replicas can reconstruct their state from S3.
- S3 requests increase write latency and operational costs.
- The event log grows with every write operation.
- Ordering is guaranteed within each logical shard,
  but not across different shards.
