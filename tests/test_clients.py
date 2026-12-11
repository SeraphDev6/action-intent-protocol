"""The client library and the switch scanner, against a real broker on a real socket."""

import asyncio

from aip_broker import Broker
from aip_broker.server import serve
from aip_client import ProviderClient, SourceClient, connect
from aip_scan import Scanner
from harness import run, until

TEXT = {"type": "object", "properties": {"text": {"type": "string"}}, "required": ["text"]}


def labels(scanner):
    return [item.label for item in scanner.items]


async def scan_to(scanner, label):
    await until(lambda: label in labels(scanner))
    while scanner.highlighted.label != label:
        scanner.tick()


def test_one_switch_drives_a_provider_end_to_end(tmp_path):
    @run
    async def scenario():
        path = tmp_path / "broker.sock"
        server = await serve(Broker(), path=path)
        notes: list[str] = []
        calls: list[str] = []

        provider = ProviderClient(await connect(path), name="Notes", provider="org.example.notes")

        @provider.action("note.add", title="Add note", effect="reversible", undo="note.remove", params=TEXT)
        async def add(params):
            calls.append("add")
            notes.append(params["text"])
            return [{"summary": f"Added {params['text']}", "undo": {"action": "note.remove", "params": params}}]

        @provider.action("note.remove", title="Remove note", effect="reversible", undo="note.add", params=TEXT)
        async def remove(params):
            notes.remove(params["text"])

        @provider.action("note.clear", title="Clear notes", effect="irreversible", risk=2)
        async def clear(params):
            notes.clear()
            return [{"summary": "All notes cleared"}]

        await provider.start()
        await provider.offer(
            [{"action": "note.add", "params": {"text": "milk"}, "label": "Add milk", "weight": 0.5},
             {"action": "note.clear"}]
        )
        serving = asyncio.create_task(provider.run())

        client = SourceClient(await connect(path), name="switch", modality="switch", reports_confidence=False)
        await client.start()
        scanner = Scanner(client)

        async def listen():
            async for message in client.events():
                await scanner.handle(message)

        listening = asyncio.create_task(listen())
        await client.engage()
        try:
            # One press on the first item: reversible and certain, so it runs at once.
            await scan_to(scanner, "Add milk")
            assert scanner.index == 0
            await scanner.press()
            await until(lambda: notes == ["milk"])
            await until(lambda: scanner.status == "Completed: Added milk")

            # Undo, then redo, each one press away.
            await scan_to(scanner, "Undo: Added milk")
            await scanner.press()
            await until(lambda: notes == [])
            await scan_to(scanner, "Redo: Add note")
            await scanner.press()
            await until(lambda: notes == ["milk"])

            # An irreversible action asks first, and the highlight starts on "No".
            await scan_to(scanner, "Clear notes")
            await scanner.press()
            await until(lambda: scanner.mode == "confirm")
            assert scanner.highlighted.id == "deny"
            await scanner.press()
            await until(lambda: scanner.status == "Denied")
            assert notes == ["milk"]

            await scan_to(scanner, "Clear notes")
            await scanner.press()
            await until(lambda: scanner.mode == "confirm")
            scanner.tick()
            assert scanner.highlighted.id == "approve"
            await scanner.press()
            await until(lambda: notes == [])

            # Stop listening, then start again with one press.
            await scan_to(scanner, "Stop listening")
            await scanner.press()
            assert scanner.mode == "paused" and labels(scanner) == ["Start listening"]
            await scanner.press()
            await until(lambda: "Add milk" in labels(scanner))
            assert not provider.problems
        finally:
            listening.cancel()
            serving.cancel()
            await client.conn.close()
            await provider.conn.close()
            server.close()
            await server.wait_closed()

    scenario()


def test_a_provider_never_repeats_work_for_the_same_idempotency_key(tmp_path):
    @run
    async def scenario():
        sent, ran = [], []

        class Loopback:
            token = None

            async def send(self, message):
                sent.append(message)

        provider = ProviderClient(Loopback(), name="Notes", provider="n")

        @provider.action("note.add", title="Add", effect="irreversible")
        async def add(params):
            ran.append(params)

        invoke = {"type": "action.invoke", "invocation": "i1", "action": "note.add", "params": {}, "idempotency_key": "k1"}
        await provider._perform(invoke)
        await provider._perform(invoke)
        assert len(ran) == 1
        assert [m["state"] for m in sent] == ["running", "completed", "completed"]

    scenario()
