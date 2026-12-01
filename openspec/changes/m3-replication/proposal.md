# M3: Adding durability with replication

## Goal

Extend the existing key-value store with replication and
durability while preserving its REST API, coordinator,
consistent-hash ring and two logical shards.

## Architecture

- Three replicas per logical shard.
- One leader and two followers.
- Durable S3 event log with a separate prefix per shard.
- Increasing per-shard event sequence numbers.
- Asynchronous follower synchronization.
- Local persistence of applied events and replication offsets.
- Quorum configuration: N=3, W=1, R=3.

## Acceptance criteria

- Shards A and B each have one leader and two followers.
- Writes are routed to the corresponding shard leader.
- Leaders persist ordered write and delete events before acknowledgment.
- Followers consume events and maintain replication offsets.
- Restarted followers synchronize only missed events when local state is available.
- Replicas rebuild from S3 when local state is unavailable.
- Read load is distributed across active replicas.
- Quorum reads satisfy R + W > N and return the newest version.
- YCSB results are recorded and compared against the M2 baseline.

## Implementation status

All three replicas participate concurrently in each quorum read.
With R=3, every replica receives every read for its logical shard.
This provides quorum consistency but does not implement independent
read-request load balancing.

## Architecture decisions

- ADR-008: Quorum configuration.
- ADR-009: Replica synchronization.
- ADR-010: Event log structure and ordering.
