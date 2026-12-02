# ADR-011: Monitoring architecture and metrics

## Decision

Use Prometheus for metrics collection and Grafana for
visualization and alerting.

Deploy both services on one dedicated t3.small EC2
instance in an existing public subnet.

Preserve all seven existing application instances,
the REST API, consistent hashing and S3 event logs.

Expose Prometheus-compatible metrics through /metrics
endpoints on the coordinator and shard replicas.

Prometheus will scrape all seven application instances
every 5 seconds.

Restrict monitoring access using security groups.
Grafana access will require authentication.
Prometheus will not be publicly accessible.

## Metrics

- Request duration histogram: calculate p50, p95 and p99.
- Request counter: calculate throughput.
- HTTP status counters: calculate error rates.
- Node availability: detect unreachable instances.
- Last applied event sequence: calculate replication lag.
- Pending event age: measure replication lag in seconds.
- Record count: monitor distribution across logical shards.
- Replication error counter: detect synchronization failures.

Metrics will distinguish coordinator, shard, replica
and operation where applicable.

Record keys and trace IDs will not be metric labels,
to avoid unbounded metric cardinality.

Use structured JSON logs with trace IDs propagated
from the coordinator to shard replicas.

## Alternatives

CloudWatch:
Rejected because Prometheus provides greater control
over application metrics without requiring private
instances to access additional AWS service endpoints.

Datadog and Sentry:
Rejected to avoid external service dependencies.

Monitoring on the coordinator:
Rejected because monitoring would compete with request
processing and disappear if the coordinator failed.

## Consequences

- One additional EC2 instance.
- Eight instances and sixteen vCPUs in total.
- Additional infrastructure and storage costs.
- Monitoring remains available during application node
  failures.
- Metrics can be reused for M5 autoscaling.
- The monitoring server itself is a single point of failure.
- A 5-second scrape interval limits detection granularity.
- Percentiles calculated from histograms are estimates.

Monitoring infrastructure was successfully deployed.
All seven application targets were verified.

## Metrics endpoint isolation

Expose /metrics on a dedicated TCP port (9100)
within each existing application process.
Restrict access to the monitoring server through
AWS security groups.

Keep application ports 8080 and 8081 unchanged.
Metrics collection must not perform S3 requests.


## Infrastructure and configuration lifecycle

- Separate CloudFormation stack: kv-monitoring.
- Prometheus scrape interval: 5 seconds.
- Prometheus scrape timeout: 3 seconds.
- Grafana alert evaluation interval: 10 seconds.
- Prometheus targets updated automatically through CI/CD.
- Dashboard and alert configurations stored in Git.
- Configuration provisioning through AWS SSM.
- Prometheus retention: 7 days, limited to 8 GB.
- Grafana access through authenticated SSM port forwarding.

The separate stack preserves monitoring history during
application redeployments.
