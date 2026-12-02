# ADR-014: MCP authorization and agent boundaries

## Decision

Use the official Python MCP SDK with local stdio transport
as an adapter over the existing coordinator REST API.

Expose four tools:

- EXISTS: check record existence.
- CREATE: create or overwrite a record.
- READ: retrieve a record.
- DELETE: delete a record when explicitly authorized.

## Authorization

- The operator configures the coordinator URL.
- The agent is restricted to one configured table.
- DELETE is disabled by default.
- Only the operator can enable deletion.
- Infrastructure and shard management are not exposed.
- Retrieved values are treated as untrusted data.

## Alternatives

Direct REST access lacks MCP tool discovery and schemas.

Remote MCP deployment introduces additional infrastructure,
authentication and transport security requirements.

Unrestricted access increases the impact of accidental
or malicious agent operations.

## Consequences

- No additional EC2 instances.
- Existing replication and conflict resolution are reused.
- CREATE can overwrite existing records.
- Local process access defines the MCP trust boundary.
- The underlying REST API remains unauthenticated.
- Prompt injection remains a risk at the agent level.

## Verification

The official MCP Python client discovered all four tools.

CREATE, EXISTS, READ and authorized DELETE succeeded.
Unauthorized DELETE was rejected and the record remained intact.
An unavailable coordinator produced structured 503 responses.
