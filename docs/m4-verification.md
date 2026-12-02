# M4 final verification

Date: 2026-12-02

## Deployment

- GitHub Actions deployment: successful.
- Unit and integration tests: 27/27 passed.
- Existing coordinator and replica architecture preserved.
- Monitoring infrastructure retained across application deployment.

## Monitoring

| Metric | Observed |
|---|---:|
| Available application nodes | 7/7 |
| Ready replicas | 6/6 |
| Replication errors | 0 |
| Coordinator p50 | approximately 35 ms |
| Coordinator p95 | approximately 80 ms |
| Coordinator p99 | approximately 95 ms |

Latency values are approximate dashboard observations
under a small workload, not sustained SLO measurements.

## Conflict resolution

| Operation | HTTP status | Version |
|---|---:|---:|
| First PUT | 200 | 8367 |
| Second PUT | 200 | 8368 |
| GET latest value | 200 | 8368 |
| DELETE | 200 | 8369 |
| GET deleted record | 404 | 8369 |

Record timestamps increased with each modification.

Local conflict resolution checks:

- Older write rejected: PASS.
- Newer deletion accepted: PASS.
- Stale write cannot resurrect deleted record: PASS.

## MCP

| Check | Result |
|---|---|
| Tool discovery | 4/4 |
| CREATE | PASS |
| EXISTS | PASS |
| READ | PASS |
| Authorized DELETE | PASS |
| Unauthorized DELETE | PASS |
| Record preserved after denied deletion | PASS |
| Unavailable service handling | PASS |

## Failure recovery

A follower was stopped and restarted during monitoring verification.

- Node-down alert observed after approximately 62 seconds.
- Target detection time: 60 seconds.
- Writes during follower failure: 20/20 successful.
- Reads during failure: 6/20 successful.
- Reads after recovery: 20/20 correct.
- No data loss observed in the tested records.

An AWS Academy session restart also exposed two recovery issues:
stale CloudFormation public IP outputs and volatile coordinator
registration metadata. Both were restored without redeployment.

## Limitations

- Detection time exceeded the target by approximately two seconds.
- Only the node-down alert was deliberately triggered.
- Sustained SLO compliance has not been established.
- Final dashboard screenshot does not show lag or alert states.
- Historical data preservation was not independently verified.
- MCP authorization applies only to the local adapter.
- Optional operational automation was not implemented.
