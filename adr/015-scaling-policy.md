# ADR-015: Scaling metrics and thresholds

## Decision

Scale between one and two logical shards.
Preserve three replicas per shard (N=3, W=1, R=3).

## Scaling policy

| Parameter | Value | Rationale |
|---|---|---|
| Scale-up READ p99 | > 1000 ms | Existing M4 latency objective. |
| Scale-up WRITE p99 | > 500 ms | Existing M4 latency objective. |
| Scale-up duration | 30 seconds | Six evaluation intervals without unnecessarily delaying provisioning. |
| Scale-down READ p99 | < 500 ms | 50% of the scale-up threshold to provide a safety margin. |
| Scale-down WRITE p99 | < 250 ms | 50% of the scale-up threshold to provide a safety margin. |
| Scale-down duration | 2 minutes | Four times the scale-up duration to avoid premature removal. |
| Cooldown after migration | 1 minute | Collect a complete latency measurement window under the new configuration. |
| Evaluation interval | 5 seconds | Matches the existing Prometheus collection interval. |
| Latency calculation window | 60 seconds | Balance responsiveness and statistical stability. |

Scale up when either threshold is exceeded for the
specified duration.

Scale down when both conditions hold for the specified
duration and single-shard capacity is sufficient.

Prevent overlapping scaling operations.

## Alternatives

- CPU-based scaling: does not measure request latency.
- Three logical shards: exceeds the nine-instance limit.
- Reduced replication: violates M3 guarantees.
- Co-located replicas: introduces shared failure risks.

## Consequences

- Deployment scales between five and eight EC2 instances.
- Existing replication guarantees are preserved.
- Different scaling thresholds reduce repeated scaling.
- Thresholds and single-shard capacity require validation.

## Verification

Use YCSB to verify scaling under gradual load increases,
sudden spikes and sustained high load.

