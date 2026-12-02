import asyncio
import os
import sys

from pathlib import Path
from mcp import ClientSession, StdioServerParameters
from mcp.client.stdio import stdio_client


async def main():
    params = StdioServerParameters(
        command=sys.executable,
        args=[str(Path("mcp/server.py").resolve())],
        env={
            **os.environ,
            "KV_MCP_TABLE": "mcp-agent",
            "KV_MCP_ALLOW_DELETE": os.environ.get("KV_MCP_ALLOW_DELETE", "false"),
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

