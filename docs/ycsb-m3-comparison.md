# M3 YCSB Benchmark and M2 Comparison

## Setup

Both milestones were benchmarked using the same configuration:

- YCSB 0.18.0-SNAPSHOT
- Custom KvRestClient binding
- 8 client threads
- 10,000 records
- 10,000 workload A operations
- 50% reads and 50% updates
- Client running on a laptop outside AWS
- AWS region: us-east-1

M2 used two shards without replication.
M3 uses two shards with three replicas each, S3-backed
event logs, asynchronous follower synchronization,
and quorum configuration N=3, W=1, R=3.

## Results

| Metric | M2 | M3 | Change |
|---|---:|---:|---:|
| Load throughput (ops/sec) | 38.63 | 38.42 | -0.55% |
| Workload A throughput (ops/sec) | 24.27 | 27.47 | +13.18% |
| Load duration (s) | 258.87 | 260.31 | +0.55% |
| Workload A duration (s) | 412.05 | 364.06 | -11.65% |
| INSERT average (ms) | 173.78 | 203.51 | +17.10% |
| INSERT p50 (ms) | 173.31 | 196.61 | |
| INSERT p95 (ms) | 205.06 | 269.06 | +31.21% |
| INSERT p99 (ms) | 570.88 | 323.07 | -43.41% |
| READ average (ms) | 429.06 | 372.99 | -13.07% |
| READ p50 (ms) | 398.85 | 343.55 | |
| READ p95 (ms) | 797.70 | 527.87 | -33.83% |
| READ p99 (ms) | 854.53 | 638.98 | -25.22% |
| UPDATE average (ms) | 192.46 | 183.08 | -4.87% |
| UPDATE p50 (ms) | 176.00 | 174.08 | |
| UPDATE p95 (ms) | 209.79 | 222.46 | +6.04% |
| UPDATE p99 (ms) | 585.73 | 270.85 | -53.76% |
| Successful inserts | 10000 | 10000 | |
| Successful reads | 4969 | 4912 | |
| Successful updates | 5031 | 5088 | |
| Success rate | 100% | 100% | Unchanged |

## Analysis

M3 maintained approximately the same load throughput as M2,
while workload A throughput increased by 13.18%.

Average insert latency increased by 17.10%. This is consistent
with the additional work required to persist each write to S3
before acknowledging it, although the benchmark does not
isolate the cost of S3 persistence.

Average read and update latencies decreased. Tail latency
(p99) also decreased for all three operation types.

The results demonstrate that the replicated implementation
can sustain a comparable end-to-end workload without
operation failures under normal operating conditions.

## Limitations

Both benchmarks were conducted over the public internet.
Network latency and variability influence the measurements.

The benchmarks were performed on different dates and the
read/update operation counts differ slightly due to workload
randomness.

Only one benchmark execution per milestone is compared.
Consequently, the observed improvement cannot be attributed
exclusively to replication or treated as a statistically
established performance improvement.

With R=3, every quorum read contacts all three replicas.
Replication therefore does not reduce the number of requests
handled by each replica under this configuration.

## Raw results

M2:
- raw/ycsb-load-a.txt
- raw/ycsb-run-a.txt

M3:
- raw/ycsb-m3-load-a.txt
- raw/ycsb-m3-run-a.txt
