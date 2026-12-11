# Milestone 5 — Verification

## 1. Autoscaling

| Metric | Scale-up | Scale-down |
|---|---|---|
| READ p99 | > 1 s | < 0.5 s |
| WRITE p99 | > 0.5 s | < 0.25 s |
| Condition | OR | AND |
| Duration | 30 s | 120 s |
| Throughput | — | ≤ 21 ops/s |

### Results

| Metric | Scale-up | Scale-down |
|---|---|---|
| Logical shards | 1 → 2 | 2 → 1 |
| Replicas | 3 → 6 | 6 → 3 |
| EC2 instances | 5 → 8 | 8 → 5 |
| Automatic execution | Successful | Successful |

Scale-up was triggered at READ p99 = 2.917 s and WRITE p99 = 1.500 s.

Scale-up completed in 9 min 10 s. Grafana confirmed traffic on the newly added shard B.

## 2. Shard Rebalancing

| Metric | Scale-up | Scale-down |
|---|---:|---:|
| Migrated records | 4,889 | 4,889 |
| Synchronized events | 0 | 45 |
| Write freeze (s) | 0.323 | 11.835 |
| Migration completed | Yes | Yes |

### Physical record distribution after scale-up

| Shard | Records | Share |
|---|---:|---:|
| A | 10,020 | 67.47% |
| B | 4,830 | 32.53% |

Obsolete source copies are retained after migration. Exact logical before-and-after distribution remains unverified.

## 3. AI Operations Agent

The agent uses `qwen2.5:3b` via Ollama and consumes live Prometheus metrics and derived alert conditions.

### Model output

```json
{
  "model": "qwen2.5:3b",
  "metrics": {
    "read_p99": 0.23179999999999965,
    "write_p99": 0.1177499999999996,
    "throughput": 14.363636363636363,
    "active_shards": 2.0,
    "unavailable_nodes": 0.0,
    "ready_replicas": 6.0,
    "error_rate": 0.0,
    "max_replication_lag_seconds": 0.0,
    "shard_sizes": [
      {
        "shard": "b",
        "records": 4830
      },
      {
        "shard": "a",
        "records": 10020
      }
    ]
  },
  "alert_conditions": [],
  "recommendation": {
    "action": "no_action",
    "reason": "The system is healthy with no alerts and all observed metrics within acceptable thresholds. The current configuration is stable and no scaling actions are required based on the provided metrics.",
    "evidence": [
      "No alerts are present.",
      "Error rate is 0.0, which is within the healthy range.",
      "Read and write p99 latencies are 0.23 and 0.12 seconds, respectively, which are below the thresholds for scale-up.",
      "Throughput is 14.36 operations per second, which is below the scale-down limit of 21 operations per second.",
      "Active shards are at the expected level of 2.",
      "Ready replicas are at the expected level of 6.",
      "No unavailable nodes are reported."
    ],
    "risks": [
      "The system is currently at the expected number of active shards and ready replicas.",
      "The current throughput is below the scale-down limit, so no action is needed based on throughput alone.",
      "The read and write p99 latencies are below the thresholds for scale-up, so no action is needed based on latency alone."
    ],
    "next_steps": [
      "Continue monitoring the system to ensure sustained health conditions."
    ],
    "requires_human_approval": true,
    "executed": false
  }
}
```

The recommendation is advisory. The agent consumes derived alert conditions rather than actual Grafana alert states and cannot verify sustained scaling conditions from a single snapshot.

[Raw agent output](raw/m5-agent-final.json)

## 4. Health Checks and Benchmarks

Health checks verified three registered replicas per shard, completed migration, no recovery requirement and build version reporting.

Verified build: `a8c8d1fe99dd724907f6b09abf55946894c22625`

### YCSB results

Workload A, 10,000 records, autoscaling enabled.

All p99 latency values are in seconds.

| Workload | Threads | Duration (s) | Ops/s | READ p99 | UPDATE p99 | Success |
|---|---:|---:|---:|---:|---:|---:|
| Gradual | 8 | 121 | 20.72 | 1.109 | 0.633 | 100% |
| Gradual | 16 | 121 | 33.22 | 1.321 | 0.688 | 100% |
| Gradual | 32 | 120 | 38.19 | 2.853 | 0.908 | 96.74% |
| Gradual | 64 | 122 | 46.69 | 3.154 | 2.779 | 99.35% |
| Spike | 64 | 302 | 50.88 | 2.826 | 1.725 | 99.95% |
| Sustained | 8 | 241 | 9.91 | 0.704 | 0.278 | 98.62% |
| Post-scale-up | 16 | 90 | 24.54 | 0.589 | 0.385 | 100% |

### Scaling response

| Workload | Result |
|---|---|
| Gradual | Automatic scale-up |
| Spike | Automatic scale-up |
| Sustained moderate load | Automatic scale-down |
| Post-scale-up | New shard handling requests |

The spike ended before scale-up completed. Sustained high-load behavior was not separately verified.

### Raw evidence

- [Gradual — 8 threads](raw/ycsb-m5-gradual-8.txt)
- [Gradual — 16 threads](raw/ycsb-m5-gradual-16.txt)
- [Gradual — 32 threads](raw/ycsb-m5-gradual-32.txt)
- [Gradual — 64 threads](raw/ycsb-m5-gradual-64.txt)
- [Spike](raw/ycsb-m5-spike.txt)
- [Sustained](raw/ycsb-m5-sustained.txt)
