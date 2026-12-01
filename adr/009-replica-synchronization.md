# ADR-009: Sync between replicas

## Decision

Use asynchronous pull-based replication over HTTP.

Each follower maintains a persistent record of its
last applied event sequence number (offset).

Followers periodically request events from the leader
starting after their last applied offset.

The initial polling interval is 500 milliseconds.

## Alternatives rejected

- Push-based replication: requires additional retry
  and delivery tracking logic on the leader.
- External message brokers: introduce additional
  infrastructure and dependencies..

## Consequences

- The existing HTTP communication is reused.
- Followers recover only missed events after restart.
- Writes do not wait for follower synchronization.
- Replication lag depends on polling frequency,
  network latency and processing time.
