# ADR-009: Replicas sync

## Decision

- Use asynchronous pull-based replication through Amazon S3.
- The leader stores write events in S3.
- Each follower tracks the sequence number of its last
  successfully applied event.
- Followers poll S3 every 500 milliseconds for new events
  and apply them in sequence order.
- After restarting, a follower restores its locally persisted
  state and retrieves only the events it has not yet processed.
- If local state is unavailable, the replica reconstructs
  its entire state from S3.

## Alternatives rejected

- Direct HTTP polling: synchronization depends on leader
  availability. Unreplicated events may be lost if the
  leader's local storage is destroyed.
- Push-based replication: requires additional delivery
  tracking and retry mechanisms.
- External message brokers: introduce additional
  infrastructure and dependencies.

## Consequences

- Followers can synchronize even when the leader is unavailable.
- Writes do not wait for follower synchronization.
- Replicas may temporarily contain outdated values.
- Frequent polling introduces additional S3 requests.
- Local state and the last applied sequence number must
  be persisted consistently.
