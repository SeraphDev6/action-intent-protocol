"""Deltas, rate limiting, policy, redo, small candidate sets, and transport auth."""

import asyncio
import json
import os
import random

from aip_broker import Broker, Policy, Rule
from aip_broker import server as server_module
from aip_broker.delta import apply, diff
from aip_broker.server import serve
from harness import FakePeer, complete, intent, mail, run, source

ARCHIVED = [
    {"summary": "Message moved to Archive", "undo": {"action": "mail.unarchive", "params": {"message": "m-1"}}}
]


# --- deltas -------------------------------------------------------------------


def test_diff_then_apply_reproduces_the_new_set():
    rng = random.Random(7)
    pool = [{"cid": f"c{i}", "label": f"Item {i}"} for i in range(12)]
    checked = 0
    for _ in range(500):
        old = rng.sample(pool, rng.randint(0, 8))
        new = rng.sample(pool, rng.randint(0, 8))
        if rng.random() < 0.3 and new:
            new[0] = {**new[0], "label": "Renamed"}
        change = diff(old, new)
        if change is None:
            continue  # kept items changed order: the broker sends a snapshot instead
        checked += 1
        assert apply(old, {"remove": change[0], "add": change[1]}) == new
    assert checked > 100


class TrackingPeer(FakePeer):
    """A source that keeps its candidate set up to date the way a real client would."""

    def __init__(self) -> None:
        super().__init__()
        self.cands: list[dict] = []
        self.current_rev = 0

    async def send(self, message):
        await super().send(message)
        if message["type"] == "candidates.snapshot":
            self.cands, self.current_rev = message["candidates"], message["rev"]
        elif message["type"] == "candidates.delta":
            assert message["base"] == self.current_rev
            self.cands, self.current_rev = apply(self.cands, message), message["rev"]


@run
async def test_a_source_that_accepts_deltas_stays_in_step_with_the_broker():
    broker = Broker()
    provider = await mail(broker)
    src = TrackingPeer()
    await broker.handle(src, {"type": "hello", "role": "source", "name": "gaze", "deltas": True, "can_confirm": True})
    await broker.handle(src, {"type": "engage", "on": True})
    assert len(src.of("candidates.snapshot")) == 1

    archive = next(c["cid"] for c in src.cands if c["label"] == "Archive message")
    await broker.handle(src, {"type": "intent", "rev": src.current_rev, "ranked": [{"cid": archive, "p": 0.9}]})
    await complete(broker, provider, side_effects=ARCHIVED)

    assert src.of("candidates.delta"), "changes after the first snapshot arrive as deltas"
    assert len(src.of("candidates.snapshot")) == 1
    assert [c["label"] for c in src.cands] == [
        "Archive message", "Send reply", "Next message", "Undo: Message moved to Archive", "Stop listening",
    ]
    undo_delta = src.last("candidates.delta")
    assert undo_delta["remove"] == [] and [a["cid"] for a in undo_delta["add"]] == ["$undo"]


# --- rate limiting ------------------------------------------------------------


@run
async def test_a_flooding_peer_is_rate_limited_then_recovers():
    now = [0.0]
    broker = Broker(rate_per_s=10, burst=5, clock=lambda: now[0])
    peer = FakePeer()
    await broker.handle(peer, {"type": "hello", "role": "source", "name": "flood"})
    for _ in range(6):
        await broker.handle(peer, {"type": "engage", "on": False})
    assert peer.codes() == ["rate_limited", "rate_limited"]  # hello + 4 fit the burst of 5
    now[0] = 1.0
    await broker.handle(peer, {"type": "engage", "on": True})
    assert peer.of("candidates.snapshot")


# --- policy -------------------------------------------------------------------


@run
async def test_policy_can_raise_risk_so_a_low_risk_action_asks_first():
    policy = Policy(rules=[Rule(match="org.example.mail/mail.archive", min_risk=2)])
    broker = Broker(policy=policy)
    provider = await mail(broker)
    src = await source(broker)
    await intent(broker, src, [(src.cid("Archive"), 0.99)])
    assert src.of("confirm.request") and not provider.of("action.invoke")


@run
async def test_policy_can_never_lower_declared_risk():
    policy = Policy(rules=[Rule(match="*/mail.send", min_risk=0)])
    broker = Broker(policy=policy)
    provider = await mail(broker)
    src = await source(broker)
    await intent(broker, src, [(src.cid("Send"), 1.0)])
    assert src.of("confirm.request") and not provider.of("action.invoke")


def test_policy_loads_from_a_json_file(tmp_path):
    path = tmp_path / "policy.json"
    path.write_text(json.dumps({"rules": [{"match": "*/*.delete*", "irreversible": True}]}))
    assert Policy.load(path).rules[0].irreversible is True


# --- redo ---------------------------------------------------------------------


@run
async def test_an_undone_action_can_be_redone():
    broker = Broker()
    provider = await mail(broker)
    src = await source(broker)
    await intent(broker, src, [(src.cid("Archive"), 0.9)])
    await complete(broker, provider, side_effects=ARCHIVED)
    await intent(broker, src, [("$undo", 0.9)])
    await complete(broker, provider)
    assert "Redo: Archive message" in src.labels()

    await intent(broker, src, [("$redo", 0.9)])
    redo = provider.last("action.invoke")
    assert redo["action"] == "mail.archive" and redo["params"] == {"message": "m-1"}
    await complete(broker, provider, side_effects=ARCHIVED)
    labels = src.labels()
    assert any(label.startswith("Undo") for label in labels) and not any(label.startswith("Redo") for label in labels)


@run
async def test_a_new_change_clears_the_redo_history():
    broker = Broker()
    provider = await mail(broker)
    src = await source(broker)
    await intent(broker, src, [(src.cid("Archive"), 0.9)])
    await complete(broker, provider, side_effects=ARCHIVED)
    await intent(broker, src, [("$undo", 0.9)])
    await complete(broker, provider)

    await intent(broker, src, [(src.cid("Send"), 1.0)])
    request = src.last("confirm.request")
    await broker.handle(src, {"type": "confirm.response", "invocation": request["invocation"], "answer": "approve"})
    await complete(broker, provider, side_effects=[{"summary": "Reply sent"}])
    assert not any(label.startswith("Redo") for label in src.labels())


# --- small candidate sets -----------------------------------------------------


@run
async def test_a_three_choice_source_reaches_everything_through_the_menu():
    broker = Broker()
    provider = await mail(broker)
    src = await source(broker, max_choices=3)
    first = src.last("candidates.snapshot")["candidates"]
    assert [c["cid"] for c in first[1:]] == ["$more", "$menu"] and len(first) == 3

    await intent(broker, src, [(src.cid("Archive"), 0.9)])
    await complete(broker, provider, side_effects=ARCHIVED)
    assert len(src.last("candidates.snapshot")["candidates"]) <= 3

    await intent(broker, src, [("$menu", 0.9)])
    menu = src.labels()
    assert menu[-1] == "Back" and len(menu) <= 3
    seen = set(menu)
    for _ in range(3):
        if "$more" in [c["cid"] for c in src.last("candidates.snapshot")["candidates"]]:
            await intent(broker, src, [("$more", 0.9)])
            seen |= set(src.labels())
    assert {"Undo: Message moved to Archive", "Stop listening"} <= seen

    while "Undo: Message moved to Archive" not in src.labels():
        await intent(broker, src, [("$more", 0.9)])
    await intent(broker, src, [("$undo", 0.9)])
    assert provider.last("action.invoke")["action"] == "mail.unarchive"
    assert "Back" not in src.labels()  # an action taken from the menu returns to the main view


# --- transport auth -----------------------------------------------------------


async def _line(reader):
    return json.loads(await asyncio.wait_for(reader.readline(), 2))


@run
async def test_tcp_refuses_a_hello_without_the_right_token():
    server = await serve(Broker(), tcp=("127.0.0.1", 0), token="right")
    port = server.sockets[0].getsockname()[1]
    try:
        for hello in (
            {"type": "hello", "role": "source", "name": "x"},
            {"type": "hello", "role": "source", "name": "x", "token": "wrong"},
            {"type": "engage", "on": True, "token": "right"},
        ):
            reader, writer = await asyncio.open_connection("127.0.0.1", port)
            writer.write((json.dumps(hello) + "\n").encode())
            await writer.drain()
            assert (await _line(reader))["code"] == "unauthorized"
            assert await asyncio.wait_for(reader.read(), 2) == b""  # the broker closed the connection
            writer.close()
    finally:
        server.close()
        await server.wait_closed()


def test_tcp_cannot_be_served_without_a_token():
    @run
    async def scenario():
        try:
            await serve(Broker(), tcp=("127.0.0.1", 0))
        except ValueError:
            return True
        return False

    assert scenario() is True


def test_unix_socket_refuses_another_users_process(tmp_path, monkeypatch):
    monkeypatch.setattr(server_module, "peer_uid", lambda writer: os.getuid() + 1)

    @run
    async def scenario():
        path = tmp_path / "broker.sock"
        server = await serve(Broker(), path=path)
        try:
            reader, writer = await asyncio.open_unix_connection(str(path))
            assert (await _line(reader))["code"] == "unauthorized"
            writer.close()
        finally:
            server.close()
            await server.wait_closed()

    scenario()


def test_unix_socket_reports_the_real_peer_uid(tmp_path):
    seen = []
    real = server_module.peer_uid

    @run
    async def scenario():
        path = tmp_path / "broker.sock"
        server = await serve(Broker(), path=path)
        try:
            reader, writer = await asyncio.open_unix_connection(str(path))
            writer.write(b'{"type":"hello","role":"source","name":"x"}\n')
            await writer.drain()
            assert (await _line(reader))["type"] == "welcome"
            writer.close()
        finally:
            server.close()
            await server.wait_closed()

    import pytest

    mp = pytest.MonkeyPatch()
    mp.setattr(server_module, "peer_uid", lambda writer: seen.append(real(writer)) or seen[-1])
    try:
        scenario()
    finally:
        mp.undo()
    assert seen == [os.getuid()]
