"""Single-switch scanning source for AIP.

The highlight moves through the candidates on a timer. One press selects
whatever is highlighted. That is the whole interaction, so anything that can
press one key or close one switch can drive every action the broker offers.

``Scanner`` holds the logic and has no terminal code, so it can sit behind
any display.
"""

from dataclasses import dataclass
from typing import Any, Callable

from aip_client import SourceClient

ENGAGE = "$engage"


@dataclass
class Item:
    id: str
    label: str
    note: str = ""


class Scanner:
    def __init__(self, client: SourceClient, on_change: Callable[[], None] | None = None) -> None:
        self.client = client
        self.on_change = on_change or (lambda: None)
        self.items: list[Item] = []
        self.index = 0
        self.mode = "candidates"  # candidates | confirm | paused
        self.request: dict[str, Any] | None = None
        self.status = ""

    @property
    def highlighted(self) -> Item | None:
        return self.items[self.index] if self.items else None

    def tick(self) -> None:
        """Move the highlight to the next item."""
        if self.items:
            self.index = (self.index + 1) % len(self.items)
            self.on_change()

    async def press(self) -> None:
        """The switch was activated: select what is highlighted."""
        item = self.highlighted
        if item is None:
            return
        if self.mode == "paused":
            self.mode = "candidates"
            await self.client.engage(True)
        elif self.mode == "confirm" and self.request is not None:
            invocation = self.request["invocation"]
            self.mode, self.request = "candidates", None
            self._show_candidates()
            await self.client.confirm(invocation, item.id)
        else:
            if item.id == "$disengage":
                self.mode = "paused"
                self.items, self.status = [Item(ENGAGE, "Start listening")], "Paused"
            await self.client.select(item.id)
        self.index = 0
        self.on_change()

    def _show_candidates(self) -> None:
        self.items = [Item(c["cid"], c["label"], c.get("from", "")) for c in self.client.candidates]
        self.index = 0

    async def handle(self, message: dict[str, Any]) -> None:
        """Feed every message from ``client.events()`` through here."""
        kind = message.get("type")
        if kind in ("candidates.snapshot", "candidates.delta"):
            if self.mode == "candidates":
                self._show_candidates()
        elif kind == "confirm.request":
            self.mode, self.request = "confirm", message
            # "No" comes first: a press at the wrong moment should cancel, never approve.
            self.items = [Item("deny", "No, cancel"), Item("approve", "Yes", message["summary"])]
            self.index = 0
            self.status = f"Confirm: {message['summary']}"
        elif kind == "action.status":
            effects = "; ".join(e["summary"] for e in message.get("side_effects", []))
            self.status = message["state"].capitalize() + (f": {effects}" if effects else "")
        elif kind == "problem":
            self.status = message.get("title", message.get("code", "Problem"))
            if self.mode == "confirm" and message.get("code", "").startswith("approval_"):
                self.mode, self.request = "candidates", None
                self._show_candidates()
        self.on_change()
