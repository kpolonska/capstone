# ADR-015: Scaling metrics and thresholds

## Decision

Scale between one and two logical shards.
Preserve three replicas per shard (N=3, W=1, R=3).

## Scaling policy

| Parameter | Value |
|---|---|
| Scale-up READ p99 | > 1000 ms |
| Scale-up WRITE p99 | > 500 ms |
| Scale-up duration | 30 seconds |
| Scale-down READ p99 | < 500 ms |
| Scale-down WRITE p99 | < 250 ms |
| Scale-down duration | 5 minutes |
| Cooldown after migration | 5 minutes |
| Evaluation interval | 5 seconds |
| Latency calculation window | 60 seconds |

Scale up when either latency threshold is exceeded.
Scale down when both conditions hold and single-shard
capacity is sufficient.

Prevent overlapping scaling operations.

## Alternatives

- CPU-based scaling: does not measure request latency.
- Three logical shards: exceeds the nine-instance limit.
- Reduced replication: violates M3 guarantees.
- Co-located replicas: introduces shared failure risks.

## Consequences

- Deployment scales between five and eight EC2 instances.
- Scaling preserves existing replication guarantees.
- Different scale-up and scale-down thresholds prevent
  frequent scaling.
- Thresholds and single-shard capacity require validation.

## Verification

Use YCSB to verify scaling under gradual load increases,
sudden spikes and sustained high load.
