# ADR-013: Timestamp-based conflict resolution

## Decision

Implement Last-Write-Wins (LWW) using record timestamps.

Preserve the existing single-leader architecture,
S3 event log, consistent hashing and N=3, W=1, R=3 quorum.

## Implementation

- Preserve sequential event versions for replication.
- Generate nanosecond timestamps on the shard leader.
- Ensure timestamps increase even if the system clock moves backwards.
- Persist timestamps in S3 and local event logs.
- Compare records using (timestamp, event sequence).
- Use the event sequence to break timestamp ties.
- Ignore stale record updates while advancing the replication sequence.
- Retain timestamps and versions for deleted records.
- Resolve coordinator quorum reads using the same comparison rule.
- Preserve the existing X-Version HTTP header.
- Add an X-Record-Timestamp HTTP header.

## Backward compatibility

Existing events without timestamps receive timestamp 0.
Their relative ordering remains determined by event sequence.

New timestamped events take precedence over legacy events.

Restore the highest observed timestamp during event replay
to preserve monotonic timestamp generation after restart.

## Alternatives

Vector clocks:
Rejected because the current single-leader architecture
does not require tracking concurrent independent writers.

Sequence-only versioning:
Already implemented in M3, but does not satisfy the M4
requirement for timestamp or vector-clock versioning.

Custom merge:
Rejected because values are arbitrary bytes without
application-specific merge semantics.

## Consequences

- Deterministic conflict resolution.
- Existing S3 data remains readable.
- Stale updates cannot resurrect deleted records.
- Additional timestamp metadata per record and event.
- LWW discards conflicting older values rather than merging them.
- No additional infrastructure or network requests.
- Independent multi-leader writes remain unsupported.

## Acceptance criteria

- New writes contain persistent timestamps.
- Newer timestamps win over older timestamps.
- Equal timestamps are resolved by event sequence.
- Stale writes cannot override newer deletions.
- Replication continues after rejecting a stale update.
- Legacy events remain readable.
- Timestamp ordering survives restart and clock rollback.
- Coordinator reads select the newest record.
- Existing application and monitoring tests continue to pass.
