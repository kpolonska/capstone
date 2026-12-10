\# ADR-016: Shard rebalancing



\## Decision



Use two-stage shard migration with background snapshot

copying and a bounded write freeze during final synchronization.



Introduce intermediate background synchronization only

if performance testing demonstrates that it is necessary.



\## Algorithm



1\. Provision three replicas of the new shard.

2\. Calculate the candidate hash ring.

3\. Take a snapshot and record its event sequence.

4\. Copy records whose ownership changes.

5\. Keep the original ring serving reads and writes.

6\. Temporarily pause new writes and drain in-flight writes.

7\. Determine the final committed event sequence.

8\. Retrieve events generated since the initial snapshot.

9\. Transfer updates, new records and deletions whose

&#x20;  ownership changes.

10\. Verify data consistency across all three destination replicas.

11\. Activate the new ring atomically.

12\. Resume queued writes using the new ring.

13\. Clean up migrated records.



Scale-down follows the reverse migration process.

Terminate the removed shard only after successful migration.



\## Migration policy



| Parameter | Value | Rationale |

|---|---|---|

| Maximum write freeze | 60 seconds | Allow final synchronization and verification under real AWS network and storage latency. |
| Client write waiting timeout | 65 seconds | Bound individual client waiting time during migration. |

| Read availability | Continuous | Keep the original ring active until cutover. |

| Destination readiness | All three replicas | Preserve existing quorum guarantees. |

| Migration scope | Changed ownership only | Minimize data transfer. |

| Synchronization stages | Two | Minimize implementation complexity. |



\## Failure handling



\- Abort cutover if the freeze limit is exceeded.

\- Resume writes using the original ring only when
  write barriers and metadata are confirmed safe.
- Otherwise block writes until recovery is completed.

\- Keep the original ring authoritative until successful cutover.

\- Preserve record timestamps and deletion markers.

\- Verify that all committed events since the snapshot

&#x20; have been processed.

\- Prevent historical S3 events from restoring outdated records.

\- Bound the write queue to prevent memory exhaustion.

\- Persist migration progress and ownership decisions

&#x20; to support recovery.

\- Do not remove source records before successful cutover.

\- Ensure unfinished migration operations cannot corrupt

&#x20; authoritative records after an aborted cutover.



\## Alternatives



\- Full migration freeze: prolonged write interruption.

\- Dual writes: complex consistency and failure handling.

\- Immediate ring activation: risks incomplete reads.

\- Intermediate background synchronization: potentially

&#x20; reduces the final write freeze but introduces additional

&#x20; synchronization logic. Consider if testing demonstrates

&#x20; that the two-stage approach cannot meet the freeze limit.



\## Consequences



\- Reads remain available during migration under healthy

&#x20; replica conditions.

\- Writes continue during background snapshot copying.

\- Final synchronization temporarily increases write latency.

\- The implementation is simpler than continuous

&#x20; background synchronization.

\- The final synchronization duration depends on the

&#x20; number of modifications generated during snapshot copying.

\- Under sustained high write load, migration may fail

&#x20; to complete within the freeze limit.

\- Performance testing determines whether intermediate

&#x20; background synchronization is necessary.



\## Verification



\- Verify record distribution before and after rebalancing.

\- Test concurrent reads, writes and deletions.

\- Test creation of new records during migration.

\- Test migration failure and recovery.

\- Test aborted cutover when the freeze limit is exceeded.

\- Measure write freeze duration under different loads.

\- Verify that no records are lost during migration.

\- Verify that deleted records do not reappear.

\- Evaluate whether intermediate background synchronization

&#x20; is necessary.



## Revision after AWS verification

The original two-second freeze deadline caused a real
scale-down migration to abort after copying 4,889 records.

The deadline was increased to 60 seconds. A subsequent
scale-down completed with a measured freeze of 0.473 seconds.

The retry benefited from previously copied records, so
this result does not establish a general migration latency
guarantee.

The 60-second deadline is a safety budget, not a target
for normal write interruption.
