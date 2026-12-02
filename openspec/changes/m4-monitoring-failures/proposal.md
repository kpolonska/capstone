# M4: Monitoring and handling failures

## Goal

Extend the existing replicated key-value store with
observability, failure detection, conflict resolution
and an MCP interface for AI agents.

Preserve the existing coordinator, consistent-hash ring,
replica sets, REST API and S3-backed event logs.

## Acceptance criteria

### Monitoring

- Collect p50, p95 and p99 latency.
- Collect throughput and error rate.
- Monitor coordinator and shard replicas.
- Implement structured logging with trace IDs.
- Provide a dashboard showing cluster health,
  replication lag and shard distribution.
- Configure alerts for unavailable nodes, high p99
  latency and excessive replication lag.

### Conflict resolution

- Implement record versioning using timestamps
  or vector clocks.
- Implement Last-Write-Wins conflict resolution.
- Preserve deterministic event ordering and deletion
  semantics from M3.

### MCP server

- Expose EXISTS, CREATE, READ and DELETE tools.
- Define tool schemas and error handling.
- Define agent authorization and operation boundaries.
- Verify the server using an MCP client.

## Architecture decisions

- Metrics collection and monitoring architecture.
- Service-level objectives.
- Record versioning and conflict resolution.
- MCP authorization and agent boundaries.

## Out of scope

- Optional operational automation.
- Optional alternative conflict resolution strategies.
- M5 autoscaling and shard rebalancing.
