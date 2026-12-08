# ADR-016: Shard rebalancing

## Decision

Use incremental background migration with a bounded
write freeze during final synchronization.

## Algorithm

1. Provision three replicas of the new shard.
2. Calculate the candidate hash ring.
3. Copy records whose ownership changes.
4. Continuously synchronize concurrent updates and deletions.
5. Keep the original ring serving reads and writes.
6. Temporarily pause new writes and drain in-flight writes.
7. Synchronize remaining changes and verify replica readiness.
8. Activate the new ring atomically.
9. Resume queued writes using the new ring.
10. Clean up migrated records.

Scale-down follows the reverse migration process.
Terminate the removed shard only after successful migration.

## Migration policy

| Parameter | Value | Rationale |
|---|---|---|
| Maximum write freeze | 2 seconds | Bound the migration-related write interruption. |
| Read availability | Continuous | Keep the original ring active until cutover. |
| Destination readiness | All three replicas | Preserve existing quorum guarantees. |
| Migration scope | Changed ownership only | Minimize data transfer. |

## Failure handling

- Abort final synchronization if the freeze limit is exceeded.
- Resume queued writes using the original ring.
- Continue background synchronization before retrying.
- Preserve record timestamps and deletion markers.
- Prevent historical S3 events from restoring outdated records.
- Bound the write queue to prevent memory exhaustion.

## Alternatives

- Full migration freeze: prolonged write interruption.
- Dual writes: complex consistency and failure handling.
- Immediate ring activation: risks incomplete reads.

## Consequences

- Reads remain available during migration.
- Writes continue during background copying.
- Final synchronization temporarily increases write latency.
- Migration requires additional synchronization logic.

## Verification

- Verify record distribution before and after rebalancing.
- Test concurrent reads, writes and deletions.
- Test migration failure and recovery.
- Measure write freeze duration.
- Verify that no records are lost during migration.
