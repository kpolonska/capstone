# M5: Preparing for production

## Goal

Extend the existing replicated key-value store with
metric-based autoscaling, shard rebalancing and an
operational AI agent.

Preserve the existing coordinator, REST API,
consistent hashing, S3-backed event logs,
replication guarantees and conflict resolution.

## Acceptance criteria

### Autoscaling

- Scale between one and two logical shards.
- Maintain three replicas per active shard.
- Scale up based on sustained p99 latency.
- Scale down after sustained low latency and
  verification of sufficient remaining capacity.
- Prevent overlapping scaling operations.
- Respect the AWS Academy limit of nine EC2 instances.

### Shard rebalancing

- Support dynamic shard addition and removal.
- Migrate only records whose shard assignment changes.
- Keep the original shard serving reads during migration.
- Preserve concurrent writes and deletion semantics.
- Activate the new hash ring after migration completes.
- Verify data distribution before and after scaling.

### Ops agent

- Consume monitoring metrics and alerts.
- Propose scale-up, scale-down or rebalancing actions.
- Explain recommendations using observed metrics.
- Prevent autonomous infrastructure modifications.

### Health checks and benchmarking

- Preserve coordinator and shard health endpoints.
- Add build version endpoints.
- Run YCSB with autoscaling enabled.
- Test gradual load increase, sudden spikes and
  sustained high load.
- Record latency, throughput and active node count.

## Architecture decisions

- Scaling metrics, thresholds and infrastructure.
- Shard rebalancing and migration algorithm.
- Ops agent autonomy and authorization boundaries.

## Constraints

- Maximum nine concurrently running EC2 instances.
- Minimum three replicas per active shard.
- Preserve N=3, W=1 and R=3.
- Minimum deployment: five EC2 instances.
- Maximum deployment: eight EC2 instances.

## Out of scope

- Autonomous execution of AI-generated recommendations.
- Scaling beyond two logical shards.
- Changes to the existing replication protocol.
