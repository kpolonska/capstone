import asyncio
import os
import sys
import subprocess

from pathlib import Path
from mcp import ClientSession, StdioServerParameters
from mcp.client.stdio import stdio_client


def aws_query(*args):
    return subprocess.check_output(
        ["aws", *args, "--region", "us-east-1", "--output", "text"],
        text=True,
    ).strip()


def resolve_coordinator_url():
    configured_url = os.environ.get("KV_COORDINATOR_URL")

    if configured_url:
        return configured_url.rstrip("/")

    instance_id = aws_query(
        "cloudformation",
        "describe-stack-resource",
        "--stack-name", "kv-app",
        "--logical-resource-id", "Coordinator",
        "--query", "StackResourceDetail.PhysicalResourceId",
    )

    public_ip = aws_query(
        "ec2",
        "describe-instances",
        "--instance-ids", instance_id,
        "--query", "Reservations[0].Instances[0].PublicIpAddress",
    )

    if public_ip in ("", "None", "null"):
        raise RuntimeError("Coordinator has no public IP address")

    return f"http://{public_ip}:8080"


async def main():
    coordinator_url = resolve_coordinator_url()

    print(f"Coordinator: {coordinator_url}")

    params = StdioServerParameters(
        command=sys.executable,
        args=[str(Path(__file__).resolve().with_name("server.py"))],
        env={
            "KV_COORDINATOR_URL": coordinator_url,
            "KV_MCP_TABLE": "mcp-agent",
            "KV_MCP_ALLOW_DELETE": os.environ.get(
                "KV_MCP_ALLOW_DELETE", "false"
            ),
        },
    )

    async with stdio_client(params) as (reader, writer):
        async with ClientSession(reader, writer) as session:
            await session.initialize()

            tools = await session.list_tools()

            print("\nDISCOVERED TOOLS:")
            for tool in tools.tools:
                print(tool.name)

            operations = [
                ("CREATE", {"key": "demo", "value": "Hello from MCP"}),
                ("EXISTS", {"key": "demo"}),
                ("READ", {"key": "demo"}),
                ("DELETE", {"key": "demo"}),
                ("EXISTS", {"key": "demo"}),
            ]

            for name, arguments in operations:
                result = await session.call_tool(name, arguments)
                print(f"\n{name}:")
                for content in result.content:
                    print(getattr(content, "text", content))


if __name__ == "__main__":
    asyncio.run(main())
