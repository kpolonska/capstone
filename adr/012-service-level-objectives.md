# ADR-012: Service-level objectives

The M3 YCSB benchmark provides the following baseline:

- READ p99: 638.98 ms.
- UPDATE p99: 270.85 ms.
- INSERT p99: 323.07 ms.
- Successful operations: 100%.
- Workload A throughput: 27.47 operations per second.

## Decision

Define the following service-level indicators (SLIs):

- Request latency.
- Successful request ratio.

Define the following service-level objectives (SLOs):

- READ p99 latency <= 1000 ms.
- Write p99 latency <= 500 ms.
- Successful request ratio >= 99%.

Evaluate these objectives over rolling five-minute windows
during active lab operation.

Exclude monitoring requests and expected client errors
from the application success ratio.

Measure throughput as a diagnostic metric rather than
an SLO because throughput depends on incoming demand.

Define additional operational targets:

- Replication lag <= 5 seconds.
- Node failure detection <= 60 seconds.

## Alerting

Configure alerts for:

- Node unavailable for 30 seconds.
- READ p99 exceeding 1000 ms for one minute.
- Write p99 exceeding 500 ms for one minute.
- Server error rate exceeding 1% for one minute.
- Replication lag exceeding 5 seconds for 30 seconds.

Latency and error-rate alerts require at least 20 estimated
requests within a rolling five-minute window.

## Rationale

Latency thresholds provide headroom above the observed
M3 benchmark results.

The 99% success objective reflects the expected reliability
of the replicated store during normal operation.

Followers poll the S3 event log every 500 milliseconds.
A five-second replication lag threshold allows temporary
delays while identifying sustained synchronization problems.

Prometheus scrapes metrics every 5 seconds with a 3-second
timeout. Grafana evaluates alerts every 10 seconds.
A 5-second Grafana evaluation interval was rejected by
the installed version, so its default was retained.

## Limitations

The M3 benchmark measured end-to-end client latency,
including public internet latency.

Prometheus measures server-side request latency.
The benchmark therefore provides a reference rather
than a directly comparable server-side baseline.

Failure detection and recovery were experimentally tested.
The 60-second alert observation target was not demonstrated.
Sustained replication lag thresholds remain unvalidated.

Strict R=3 quorum reads can become unavailable when
one replica fails. The availability objective is a target,
not a guarantee.

## Consequences

- Measurable performance and reliability targets.
- Explicit alert thresholds.
- Metrics suitable for future latency-based autoscaling.
- Potential need to recalibrate thresholds after testing.


## M4 validation results

| Metric | Target | Observed |
|---|---|---|
| READ p99 | <= 1000 ms | < 160 ms |
| WRITE p99 | <= 500 ms | < 160 ms |
| Healthy workload success | >= 99% | 100% (300 requests) |
| Alert observation time | <= 60s | 62s |
| Replication recovery | All followers caught up | 0 event lag |

The latency observations come from a short functional workload.
They do not establish sustained SLO compliance.

Alert observation time includes EC2 shutdown and manual
observation delay. The original target remains unchanged.

Full results: docs/m4-monitoring-verification.md.
