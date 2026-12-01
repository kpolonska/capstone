# M3: Adding durability with replication

## Goal
Extend the key-value store with replication, so that each shard has three replicas.

## Done when
- Shards A and B each have one leader and two followers
- Writes are routed to the leader of the corresponding shard
- Leaders record write and delete operations in a durable ordered log
- Followers consume the log and maintain their replication offsets
- Restarted followers synchronize only missed events
- Read load is distributed across active replicas
- Quorum reads satisfy R + W > N and return the newest version
- YCSB results are recorded and compared against the M2 baseline
