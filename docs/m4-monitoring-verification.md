# M4 - Monitoring and Failure Recovery

## 1. Monitoring setup

| Component | Configuration |
|---|---|
| Monitoring stack | Prometheus + Grafana |
| Infrastructure | Dedicated t3.small EC2 |
| Monitored nodes | 1 coordinator + 6 replicas |
| Scrape interval | 5s |
| Scrape timeout | 3s |
| Alert evaluation | 10s |
| Dashboard | 15 panels |
| Logging | Structured JSON + trace IDs |
| Access | AWS SSM port forwarding |
| Target discovery | Automated through CI/CD |

Metrics: p50/p95/p99 latency, throughput, error rate,
node health, replication lag and shard distribution.

## 2. Alert rules

| Alert | Threshold | Duration |
|---|---|---|
| NodeDown | Node unavailable | 30s |
| HighReadLatency | p99 > 1s | 60s |
| HighWriteLatency | p99 > 500ms | 60s |
| HighErrorRate | Errors > 1% | 60s |
| HighReplicationLag | Lag > 5s | 30s |

Performance alerts require at least 20 estimated requests
within a 5-minute window.

## 3. Experimental results

### Healthy workload

| Metric | Result |
|---|---:|
| Successful writes | 100/100 |
| Successful reads | 100/100 |
| Successful deletes | 100/100 |
| Overall success rate | 100% |
| Observed coordinator p99 | <160ms |

### Failure and recovery

Stopped ShardAFollower1, executed 20 writes and 20 reads,
then restarted the instance.

Quorum: N=3, W=1, R=3.

| Metric | Before failure | During failure | After recovery |
|---|---:|---:|---:|
| Available nodes | 7/7 | 6/7 | 7/7 |
| Write success | 100% | 100% | Not tested |
| Read success | 100% | 30% | 100% |
| NodeDown alert | Normal | Firing | Normal |

| Recovery metric | Result |
|---|---|
| Alert observation time | 62s |
| Alert target | <=60s (missed by 2s) |
| Recovered records | 20/20 correct |
| Ready replicas | 6/6 |
| Replication event lag | 0 on all followers |
| Observed data loss | None |

**Conclusion:** Writes remain available during follower failure.
Reads require all three replicas. The restarted follower catches
up automatically and the alert resolves.

## 4. Limitations

- Alert timing includes EC2 shutdown and manual observation.
- Single monitoring instance: no monitoring redundancy.
- Short replication delays may occur between scrapes.
- Only NodeDown was deliberately triggered.
- External alert notifications are not configured.
- Short experiments do not establish sustained SLO compliance.
