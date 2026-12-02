# kv-store

A lightweight distributed key-value store built in five milestones.
This README covers M1 (infrastructure), M2 (sharding), and M3
(replication and durability), and M4 (monitoring and failure handling).

## Architecture

- One coordinator in a public subnet, listening on port 8080.
- Two logical shards selected using a consistent-hash ring.
- Three replicas per shard: one leader and two followers.
- Six shard instances in private subnets, listening on port 8081.
- Replicas distributed across two availability zones.
- S3-backed durable event logs.
- Asynchronous follower synchronization.
- Quorum configuration: N=3, W=1, R=3.
- One dedicated monitoring instance running Prometheus and Grafana.
- Timestamp-based Last-Write-Wins conflict resolution.
- Local MCP server for AI agent access.

The coordinator routes writes to the corresponding shard leader.
The leader persists each event to S3 before acknowledging the write.
Followers consume events in sequence and maintain local replication
offsets.

For reads, the coordinator queries all three replicas concurrently
and returns the response with the newest record timestamp, using the event sequence as a tie-breaker.

## Prerequisites

- AWS Academy Learner Lab session.
- AWS region: us-east-1.
- AWS CLI v2, Git, Python 3 and GitHub CLI.
- Valid AWS session credentials in `%USERPROFILE%\.aws\credentials`.
- AWS Session Manager plugin for internal infrastructure verification.
- Java 11 and YCSB for benchmarking.

## Repository layout

| Path | Contents |
|---|---|
| `infra/network.yaml` | VPC, subnets, route tables and S3 gateway endpoint |
| `infra/app.yaml` | Coordinator, six shard replicas and replication bucket |
| `infra/iam-readonly.yaml` | Read-only IAM policy and role, retained for review |
| `app/kvapp/` | Hash ring, coordinator, shard server and S3 event log |
| `app/tests/` | Unit and end-to-end tests |
| `app/requirements.txt` | Python dependencies |
| `.github/workflows/deploy.yml` | Automated testing and deployment |
| `adr/` | Architecture decision records |
| `openspec/changes/` | Milestone proposals |
| `docs/` | Documentation, benchmarks and verification evidence |

## Deployment

### 1. Network

Skip this step if the kv-network stack already exists.

```powershell
aws cloudformation deploy --template-file infra/network.yaml --stack-name kv-network --region us-east-1
```

### 2. Monitoring infrastructure

Deploy before the application stack:

```powershell
aws cloudformation deploy --template-file infra/monitoring.yaml --stack-name kv-monitoring --region us-east-1
```

Wait until the monitoring instance is available through SSM
and its initialization has completed.

Provision dashboards and alerting rules:

```powershell
powershell.exe -NoProfile -ExecutionPolicy Bypass -File monitoring/provision.ps1
```

### 3. Refresh GitHub credentials

```powershell
$Credentials = aws configure export-credentials --format process | ConvertFrom-Json

$Credentials.AccessKeyId | gh secret set AWS_ACCESS_KEY_ID
$Credentials.SecretAccessKey | gh secret set AWS_SECRET_ACCESS_KEY
$Credentials.SessionToken | gh secret set AWS_SESSION_TOKEN
```

### 4. Application deployment

The GitHub Actions workflow runs automatically on pushes to main.

It performs the following steps:

1. Install dependencies and run tests.
2. Package the application and its dependencies.
3. Upload the package to S3.
4. Remove previous application instances.
5. Verify available AWS Academy EC2 capacity.
6. Deploy the coordinator and six replicas.
7. Update Prometheus monitoring targets.
8. Register all replicas with the coordinator.
9. Verify registration and run a CRUD smoke test.

The two-stage deployment avoids exceeding the AWS Academy
instance limit. It introduces temporary service downtime.

### 5. Retrieve deployment outputs

```powershell
aws cloudformation describe-stacks --stack-name kv-app --query "Stacks[0].Outputs" --output table
```

## Verify

```powershell
$COORD = aws ec2 describe-instances --region us-east-1 --filters "Name=tag:Name,Values=kv-coordinator" "Name=instance-state-name,Values=running" --query "Reservations[0].Instances[0].PublicIpAddress" --output text

$URL = "http://${COORD}:8080"

curl.exe "$URL/health"
curl.exe "$URL/shards"
curl.exe -i -X PUT "$URL/tables/demo"
curl.exe -i -X PUT "$URL/tables/demo/items/hello" -d "world"
curl.exe -i "$URL/tables/demo/items/hello"
curl.exe -i -X DELETE "$URL/tables/demo/items/hello"
curl.exe -i "$URL/tables/demo/items/hello"
```

Expected results:

- Two logical shards.
- Three replicas per shard.
- Quorum configuration N=3, W=1, R=3.
- GET returns 200 and world after PUT.
- GET returns 404 after DELETE.

## Tests

Run from the repository root:

```powershell
python -m pip install -r app/requirements.txt
$env:PYTHONPATH = "$PWD\app"
python -m unittest discover -s app/tests -v
```

Tests cover:

- xxHash64 reference vectors.
- Consistent-hash ring balance and movement.
- End-to-end CRUD operations.
- S3 event ordering and persistence.
- Leader-only writes.
- Follower synchronization.
- Incremental restart recovery.
- Quorum reads and version selection.
- Replica unavailability.

## Replication and recovery

Each shard has a separate S3 event-log prefix.
Events contain an increasing sequence number, operation,
key and value when applicable.

Followers periodically retrieve events newer than their
last applied sequence number.

Local event records allow replicas to restore their state
and resume synchronization after a process or instance restart.
If local state is unavailable, the replica rebuilds its state
from the durable S3 log.

Deletion events retain version information so that quorum reads
do not return an older value after a newer deletion.

## Failure behavior

With N=3, W=1 and R=3:

- Writes require the leader and successful event persistence.
- Reads require valid responses from all three replicas.
- An unavailable follower prevents quorum reads for its shard.
- Writes can continue while a follower is unavailable.
- Restarted followers retrieve missed events.
- Automatic leader election is not implemented.

## Benchmark results

Both M2 and M3 were tested with YCSB workload A,
10,000 records, 10,000 operations and eight client threads.

| Metric | M2 | M3 |
|---|---:|---:|
| Load throughput (ops/sec) | 38.63 | 38.42 |
| Workload A throughput (ops/sec) | 24.27 | 27.47 |
| Average insert latency (ms) | 173.78 | 203.51 |
| Average read latency (ms) | 429.06 | 372.99 |
| Average update latency (ms) | 192.46 | 183.08 |
| Successful operations | 100% | 100% |

These are end-to-end measurements affected by internet
latency and network variability.

See [M3 benchmark comparison](docs/ycsb-m3-comparison.md)
for detailed results and limitations.

## Milestones

### M1: Infrastructure

- CloudFormation network infrastructure.
- Public and private subnets across two availability zones.
- IAM, quota and budget analysis.

### M2: Sharding

- Pure-Python xxHash64.
- Consistent-hash ring with 100 virtual nodes.
- Coordinator and two logical shards.
- REST API and YCSB baseline.

### M3: Replication and durability

- Three replicas per logical shard.
- S3-backed ordered event logs.
- Leader-only writes.
- Asynchronous follower synchronization.
- Incremental recovery.
- Version-based quorum reads.
- Automated deployment and benchmark comparison.
- ADR-008, ADR-009 and ADR-010.

### M4: Monitoring and failure handling

- Prometheus metrics collection on all seven application nodes.
- Grafana dashboard and five alert rules.
- Structured JSON logging with propagated trace IDs.
- Timestamp-based Last-Write-Wins conflict resolution.
- Versioned deletion markers.
- MCP tools with restricted agent permissions.
- Verified follower failure and recovery.
- ADR-011 through ADR-014.

## M4 verification

See [M4 verification](docs/m4-verification.md).

See [Monitoring verification](docs/m4-monitoring-verification.md)
for SLOs, alerting and failure experiment results.

See [Recovery procedure](docs/m4-recovery.md)
for restoring access after an AWS Academy session restart.

See [MCP documentation](mcp/README.md)
for installation, configuration and demonstration.

## Known limitations

- No API authentication or TLS.
- Coordinator is a single point of failure.
- Table metadata and replica registration are held in memory.
- No automatic leader election.
- Strict R=3 quorum reduces read availability during failures.
- Every quorum read contacts all three replicas, rather than
  distributing individual read requests among replicas.
- Follower synchronization can temporarily block local reads.
- Event logs grow without compaction.
- Adding a logical shard does not migrate existing keys.
- Application redeployment introduces temporary downtime.
- Monitoring uses one dedicated instance.
- CloudFormation public IP outputs can become stale after EC2 restarts.
- Coordinator registration and table metadata require restoration after restart.
- MCP authorization does not protect direct REST access.
- Alert notifications to external services are not configured.

## Tear down

```powershell
aws cloudformation delete-stack --stack-name kv-app
aws cloudformation wait stack-delete-complete --stack-name kv-app
aws cloudformation delete-stack --stack-name kv-monitoring
aws cloudformation wait stack-delete-complete --stack-name kv-monitoring
aws cloudformation delete-stack --stack-name kv-network
```

Delete the application stack first because it imports monitoring and network
stack values.

The replication bucket is retained intentionally to preserve
durable data. Do not delete it unless permanent data removal
is intended.

A retained replication bucket must be handled explicitly before
recreating the application stack from scratch.

