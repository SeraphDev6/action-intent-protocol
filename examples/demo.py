"""A scripted walk through the broker with a fake mail app and a fake gaze source.

Run from the project root:  python examples/demo.py
"""

import asyncio
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from aip_broker import Broker  # noqa: E402

SHOW = {"candidates.snapshot", "confirm.request", "action.invoke", "action.status", "problem"}


class Printer:
    """A peer that prints what the broker sends it."""

    def __init__(self, name: str) -> None:
        self.name = name
        self.out: list[dict] = []

    async def send(self, message: dict) -> None:
        self.out.append(message)
        kind = message["type"]
        if kind not in SHOW:
            return
        if kind == "candidates.snapshot":
            labels = " | ".join(c["label"] for c in message["candidates"])
            print(f"  broker -> {self.name}: candidates rev {message['rev']}: {labels}")
        elif kind == "confirm.request":
            print(f"  broker -> {self.name}: CONFIRM? {message['summary']} [{message['effect']}]")
        elif kind == "action.invoke":
            print(f"  broker -> {self.name}: invoke {message['action']} {message['params']}")
        elif kind == "action.status":
            effects = "; ".join(e["summary"] for e in message.get("side_effects", []))
            print(f"  broker -> {self.name}: {message['state']}" + (f" ({effects})" if effects else ""))
        else:
            print(f"  broker -> {self.name}: problem {message['code']}: {message['title']}")

    def last(self, kind: str) -> dict:
        return [x for x in self.out if x["type"] == kind][-1]

    def cid(self, label: str) -> str:
        return next(c["cid"] for c in self.last("candidates.snapshot")["candidates"] if c["label"].startswith(label))


async def main() -> None:
    broker = Broker()
    mail, gaze = Printer("mail"), Printer("gaze")

    print("1. A mail app connects, declares its actions and offers what is possible now.")
    await broker.handle(mail, {"type": "hello", "role": "provider", "name": "Mail", "provider": "org.example.mail"})
    await broker.handle(
        mail,
        {
            "type": "actions.declare",
            "actions": [
                {"action": "mail.archive", "title": "Archive message", "effect": "reversible", "risk": 1,
                 "undo": "mail.unarchive", "undo_ttl_s": 3600},
                {"action": "mail.unarchive", "title": "Move back to inbox", "effect": "reversible",
                 "undo": "mail.archive"},
                {"action": "mail.send", "title": "Send reply", "effect": "irreversible", "risk": 2},
                {"action": "mail.next", "title": "Next message", "effect": "safe"},
            ],
        },
    )
    await broker.handle(
        mail,
        {
            "type": "actions.offer",
            "offers": [
                {"action": "mail.archive", "params": {"message": "m-1"}, "weight": 0.4},
                {"action": "mail.send", "params": {"to": "sender"}, "weight": 0.3},
                {"action": "mail.next", "weight": 0.2},
            ],
        },
    )

    print("\n2. A gaze source connects and engages. It gets the candidate set.")
    await broker.handle(gaze, {"type": "hello", "role": "source", "name": "gaze-dwell", "modality": "gaze",
                               "max_choices": 6, "can_confirm": True})
    await broker.handle(gaze, {"type": "engage", "on": True})

    async def intent(label: str, p: float, none: float | None = None) -> None:
        message = {"type": "intent", "rev": gaze.last("candidates.snapshot")["rev"],
                   "ranked": [{"cid": gaze.cid(label), "p": p}]}
        if none is not None:
            message["none"] = none
        print(f"  gaze -> broker: intent '{label}' p={p}" + (f" none={none}" if none is not None else ""))
        await broker.handle(gaze, message)

    print("\n3. A weak glance: 'nothing' is more likely than any candidate. The broker waits.")
    await intent("Next", 0.3, none=0.6)

    print("\n4. A confident look at Archive: reversible and low risk, so the broker acts.")
    await intent("Archive", 0.9)
    await broker.handle(
        mail,
        {"type": "action.status", "invocation": mail.last("action.invoke")["invocation"], "state": "completed",
         "side_effects": [{"summary": "Message moved to Archive",
                           "undo": {"action": "mail.unarchive", "params": {"message": "m-1"}}}]},
    )

    print("\n5. Undo is now a candidate. Selecting it reverses the archive.")
    await intent("Undo", 0.9)
    await broker.handle(
        mail, {"type": "action.status", "invocation": mail.last("action.invoke")["invocation"], "state": "completed"}
    )

    print("\n6. Send is irreversible: however sure the source is, the broker asks first.")
    await intent("Send", 1.0)
    request = gaze.last("confirm.request")
    print("  gaze -> broker: approve p=0.7 (not counted: below 0.9)")
    await broker.handle(gaze, {"type": "confirm.response", "invocation": request["invocation"],
                               "answer": "approve", "p": 0.7})
    print("  gaze -> broker: approve p=0.95")
    await broker.handle(gaze, {"type": "confirm.response", "invocation": request["invocation"],
                               "answer": "approve", "p": 0.95})
    await broker.handle(
        mail, {"type": "action.status", "invocation": mail.last("action.invoke")["invocation"], "state": "completed",
               "side_effects": [{"summary": "Reply sent"}]}
    )


if __name__ == "__main__":
    asyncio.run(main())
