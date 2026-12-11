"""Run an MCP server as an AIP provider: ``python -m aip_mcp config.json``.

Config:

    {
      "name": "Notes",
      "provider": "org.example.notes",
      "command": "python",
      "args": ["notes_server.py"],
      "presets": [{"tool": "add_note", "params": {"text": "Call back"}, "label": "Add note: call back"}]
    }
"""

import argparse
import asyncio
import json
import sys
from pathlib import Path

from mcp import Client, StdioServerParameters

from aip_client import AipError, ProviderClient, connect

from . import bridge


async def run(args: argparse.Namespace) -> None:
    config = json.loads(Path(args.config).read_text())
    tcp = None
    if args.tcp:
        host, _, port = args.tcp.rpartition(":")
        tcp = (host or "127.0.0.1", int(port))
    params = StdioServerParameters(command=config["command"], args=config.get("args", []), env=config.get("env"))
    async with Client(params) as mcp_client:
        conn = await connect(args.socket, tcp)
        provider = ProviderClient(conn, name=config["name"], provider=config["provider"])
        try:
            await bridge(mcp_client, provider, config.get("presets"))
        finally:
            await conn.close()


def main() -> None:
    parser = argparse.ArgumentParser(prog="aip-mcp", description="Offer an MCP server's tools through an AIP broker")
    parser.add_argument("config", help="JSON file naming the MCP server command and any presets")
    parser.add_argument("--socket", help="Broker socket path")
    parser.add_argument("--tcp", help="Broker HOST:PORT, for a broker started with --tcp")
    args = parser.parse_args()
    try:
        asyncio.run(run(args))
    except KeyboardInterrupt:
        pass
    except AipError as exc:
        sys.exit(f"aip-mcp: {exc}")
    except (ConnectionError, FileNotFoundError) as exc:
        sys.exit(f"aip-mcp: {exc}")


if __name__ == "__main__":
    main()
