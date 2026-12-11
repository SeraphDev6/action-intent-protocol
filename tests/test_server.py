import asyncio
import json
import sys

import pytest

from aip_broker import Broker
from aip_broker.server import serve
from harness import run


async def _call(writer, reader, message):
    writer.write((json.dumps(message) + "\n").encode())
    await writer.drain()
    return json.loads(await asyncio.wait_for(reader.readline(), 2))


@pytest.mark.skipif(sys.platform == "win32", reason="Unix sockets")
def test_ndjson_over_a_unix_socket(tmp_path):
    @run
    async def scenario():
        path = tmp_path / "broker.sock"
        server = await serve(Broker(), path=path)
        try:
            assert (path.stat().st_mode & 0o777) == 0o600
            reader, writer = await asyncio.open_unix_connection(str(path))
            welcome = await _call(writer, reader, {"type": "hello", "role": "source", "name": "switch"})
            assert welcome["type"] == "welcome"
            snapshot = await _call(writer, reader, {"type": "engage", "on": True})
            assert snapshot["type"] == "candidates.snapshot"
            assert [c["cid"] for c in snapshot["candidates"]] == ["$disengage"]

            writer.write(b"this is not json\n")
            await writer.drain()
            problem = json.loads(await asyncio.wait_for(reader.readline(), 2))
            assert problem["code"] == "malformed_message"
            writer.close()
        finally:
            server.close()
            await server.wait_closed()

    scenario()


def test_ndjson_over_localhost_tcp():
    @run
    async def scenario():
        server = await serve(Broker(), tcp=("127.0.0.1", 0), token="secret")
        port = server.sockets[0].getsockname()[1]
        try:
            reader, writer = await asyncio.open_connection("127.0.0.1", port)
            welcome = await _call(writer, reader, {"type": "hello", "role": "provider", "name": "Mail", "provider": "m", "token": "secret"})
            assert welcome["type"] == "welcome"
            writer.close()
        finally:
            server.close()
            await server.wait_closed()

    scenario()
