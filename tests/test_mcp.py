"""The MCP adapter: tools become actions, annotations become stakes."""

import asyncio
import json

import pytest

pytest.importorskip("mcp")

from mcp import Client  # noqa: E402

import notes_server  # noqa: E402
from aip_broker import Broker  # noqa: E402
from aip_broker.server import serve  # noqa: E402
from aip_client import ProviderClient, SourceClient, connect  # noqa: E402
from aip_mcp import bridge, declaration, offers  # noqa: E402
from harness import run, until  # noqa: E402

PRESETS = [{"tool": "add_note", "params": {"text": "Call back"}, "label": "Add note: call back"}]


def test_annotations_map_to_stakes_conservatively():
    @run
    async def scenario():
        async with Client(notes_server.server) as mcp_client:
            return (await mcp_client.list_tools()).tools

    tools = scenario()
    decls = {d["action"]: d for d in map(declaration, tools)}
    assert (decls["read_notes"]["effect"], decls["read_notes"]["risk"]) == ("safe", 0)
    assert (decls["add_note"]["effect"], decls["add_note"]["risk"]) == ("irreversible", 1)
    assert (decls["clear_notes"]["effect"], decls["clear_notes"]["risk"]) == ("irreversible", 2)  # unannotated
    assert decls["add_note"]["title"] == "Add note"

    offered = offers(tools, PRESETS)
    assert {"action": "read_notes"} in offered and {"action": "clear_notes"} in offered
    assert {"action": "add_note"} not in offered  # needs text: only reachable through a preset
    assert offered[-1] == {"action": "add_note", "params": {"text": "Call back"}, "label": "Add note: call back"}


def test_an_mcp_server_is_usable_through_the_broker(tmp_path, monkeypatch):
    store = tmp_path / "notes.json"
    monkeypatch.setattr(notes_server, "STORE", store)

    @run
    async def scenario():
        path = tmp_path / "broker.sock"
        server = await serve(Broker(), path=path)
        async with Client(notes_server.server) as mcp_client:
            provider = ProviderClient(await connect(path), name="Notes", provider="org.example.notes")
            bridging = asyncio.create_task(bridge(mcp_client, provider, PRESETS))

            client = SourceClient(await connect(path), name="gaze", modality="gaze")
            await client.start()
            inbox: list[dict] = []

            async def listen():
                async for message in client.events():
                    inbox.append(message)

            listening = asyncio.create_task(listen())
            await client.engage()

            def cid(label):
                return next((c["cid"] for c in client.candidates if c["label"] == label), None)

            def last(kind):
                return next((x for x in reversed(inbox) if x["type"] == kind), None)

            try:
                await until(lambda: cid("Read notes") and cid("Add note: call back") and cid("Clear all notes"))

                # A read-only tool is safe: a fairly sure intent runs it without asking.
                await client.intent([(cid("Read notes"), 0.7)])
                await until(lambda: (last("action.status") or {}).get("state") == "completed")
                assert last("action.status")["side_effects"] == [{"summary": "No notes yet"}]

                # A tool that changes things always asks, however sure the source is.
                await client.intent([(cid("Add note: call back"), 1.0)])
                await until(lambda: last("confirm.request") is not None)
                request = last("confirm.request")
                assert request["summary"] == "Notes: Add note (text=Call back)"
                assert not store.exists()
                await client.confirm(request["invocation"], "approve", p=0.95)
                await until(lambda: store.exists() and json.loads(store.read_text()) == ["Call back"])
            finally:
                listening.cancel()
                bridging.cancel()
                await client.conn.close()
                await provider.conn.close()
                server.close()
                await server.wait_closed()

    scenario()
