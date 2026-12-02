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

Latency and error-rate alerts require sufficient request
samples to avoid misleading results during idle periods.

## Rationale

Latency thresholds provide headroom above the observed
M3 benchmark results.

The 99% success objective reflects the expected reliability
of the replicated store during normal operation.

Followers poll the S3 event log every 500 milliseconds.
A five-second replication lag threshold allows temporary
delays while identifying sustained synchronization problems.

Prometheus scrapes metrics every 15 seconds, allowing
node failures to be detected within the proposed target
under normal monitoring conditions.

## Limitations

The M3 benchmark measured end-to-end client latency,
including public internet latency.

Prometheus measures server-side request latency.
The benchmark therefore provides a reference rather
than a directly comparable server-side baseline.

Replication lag and failure detection targets have not
yet been experimentally validated.

The objectives must be reviewed after M4 testing.

Strict R=3 quorum reads can become unavailable when
one replica fails. The availability objective is a target,
not a guarantee.

## Consequences

- Measurable performance and reliability targets.
- Explicit alert thresholds.
- Metrics suitable for future latency-based autoscaling.
- Potential need to recalibrate thresholds after testing.
