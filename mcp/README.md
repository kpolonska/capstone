# MCP interface

The MCP server exposes the existing KV Store REST API
through the official Python MCP SDK using stdio transport.

## Installation

    python -m pip install -r mcp/requirements.txt

## Configuration

- KV_COORDINATOR_URL: coordinator REST endpoint.
- KV_MCP_TABLE: authorized table (default: mcp-agent).
- KV_MCP_ALLOW_DELETE: enable deletion (default: false).

## Tools

| Tool | Purpose |
|---|---|
| EXISTS | Check record existence |
| CREATE | Create or overwrite a record |
| READ | Retrieve a UTF-8 text record |
| DELETE | Delete a record when authorized |

Keys are limited to 128 characters.
Values are limited to 64 KiB.

## Demonstration

    python mcp/demo.py

The demonstration uses the official MCP Python client.

## Verification results

- Tool discovery: 4/4.
- CREATE, EXISTS, READ: passed.
- Unauthorized DELETE: rejected.
- Record preserved after unauthorized DELETE: confirmed.
- Authorized DELETE: passed.
- Record absence after deletion: confirmed.
- Unavailable coordinator: handled with a structured 503 response.

## Security limitations

Authorization is enforced by the local MCP adapter,
not by the underlying public REST API.

CREATE supports overwriting existing records.
Retrieved values are untrusted data and may contain
prompt injection attempts.

The MCP server does not execute retrieved content.

See ADR-014 for authorization decisions.
