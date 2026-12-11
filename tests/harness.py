"""In-memory peers and a fake mail provider for exercising the broker."""

import asyncio
import functools
from typing import Any

from aip_broker import Broker

MAIL_ACTIONS = [
    {
        "action": "mail.archive",
        "title": "Archive message",
        "params": {"type": "object", "properties": {"message": {"type": "string"}}, "required": ["message"]},
        "effect": "reversible",
        "risk": 1,
        "undo": "mail.unarchive",
        "undo_ttl_s": 3600,
        "idempotent": True,
    },
    {
        "action": "mail.unarchive",
        "title": "Move back to inbox",
        "params": {"type": "object", "properties": {"message": {"type": "string"}}, "required": ["message"]},
        "effect": "reversible",
        "risk": 0,
        "undo": "mail.archive",
    },
    {
        "action": "mail.send",
        "title": "Send reply",
        "params": {"type": "object", "properties": {"to": {"type": "string"}}, "required": ["to"]},
        "effect": "irreversible",
        "risk": 2,
    },
    {"action": "mail.next", "title": "Next message", "effect": "safe"},
]

MAIL_OFFERS = [
    {"action": "mail.archive", "params": {"message": "m-1"}, "weight": 0.4},
    {"action": "mail.send", "params": {"to": "sender"}, "weight": 0.3},
    {"action": "mail.next", "weight": 0.2},
]


def run(test):
    """Run an async test function without a pytest plugin."""

    @functools.wraps(test)
    def wrapper(*args, **kwargs):
        return asyncio.run(test(*args, **kwargs))

    return wrapper


class FakePeer:
    def __init__(self) -> None:
        self.out: list[dict[str, Any]] = []

    async def send(self, message: dict[str, Any]) -> None:
        self.out.append(message)

    def of(self, type_: str) -> list[dict[str, Any]]:
        return [x for x in self.out if x["type"] == type_]

    def last(self, type_: str) -> dict[str, Any]:
        return self.of(type_)[-1]

    def codes(self) -> list[str]:
        return [x["code"] for x in self.of("problem")]

    @property
    def rev(self) -> int:
        return self.last("candidates.snapshot")["rev"]

    def cid(self, label_start: str) -> str:
        for cand in self.last("candidates.snapshot")["candidates"]:
            if cand["label"].startswith(label_start):
                return cand["cid"]
        raise AssertionError(f"no candidate labelled {label_start!r}")

    def labels(self) -> list[str]:
        return [c["label"] for c in self.last("candidates.snapshot")["candidates"]]


async def mail(broker: Broker, offers: list[dict[str, Any]] | None = None) -> FakePeer:
    peer = FakePeer()
    await broker.handle(peer, {"type": "hello", "role": "provider", "name": "Mail", "provider": "org.example.mail"})
    await broker.handle(peer, {"type": "actions.declare", "actions": MAIL_ACTIONS})
    await broker.handle(peer, {"type": "actions.offer", "offers": MAIL_OFFERS if offers is None else offers})
    return peer


async def source(broker: Broker, engage: bool = True, **hello: Any) -> FakePeer:
    peer = FakePeer()
    fields = {"type": "hello", "role": "source", "name": "gaze-dwell", "modality": "gaze", "can_confirm": True}
    fields.update(hello)
    await broker.handle(peer, fields)
    if engage:
        await broker.handle(peer, {"type": "engage", "on": True})
    return peer


async def intent(broker: Broker, peer: FakePeer, ranked: list[tuple[str, float]], none: float | None = None,
                 rev: int | None = None) -> None:
    message: dict[str, Any] = {
        "type": "intent",
        "rev": peer.rev if rev is None else rev,
        "ranked": [{"cid": cid, "p": p} for cid, p in ranked],
    }
    if none is not None:
        message["none"] = none
    await broker.handle(peer, message)


async def complete(broker: Broker, provider: FakePeer, state: str = "completed",
                   side_effects: list[dict[str, Any]] | None = None) -> None:
    invocation = provider.last("action.invoke")["invocation"]
    await broker.handle(
        provider,
        {"type": "action.status", "invocation": invocation, "state": state, "side_effects": side_effects or []},
    )


async def until(condition, timeout: float = 3.0) -> None:
    """Wait for something another task will make true."""
    loop = asyncio.get_running_loop()
    deadline = loop.time() + timeout
    while not condition():
        if loop.time() > deadline:
            raise AssertionError("timed out waiting for a condition")
        await asyncio.sleep(0.005)
