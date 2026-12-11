"""Client library for the Action Intent Protocol.

``SourceClient`` is for anything that produces intents (a switch scanner, a
gaze tracker, an EEG decoder, an agent). ``ProviderClient`` is for anything
that performs actions (an app, or an adapter in front of one).
"""

import asyncio
import json
from pathlib import Path
from typing import Any, AsyncIterator, Awaitable, Callable

from aip_broker.delta import apply
from aip_broker.server import DEFAULT_TCP, LINE_LIMIT, default_socket_path, has_unix_sockets, read_token

__all__ = ["AipError", "Connection", "ProviderClient", "SourceClient", "connect"]

Handler = Callable[[dict[str, Any]], Awaitable[list[dict[str, Any]] | None]]


class AipError(Exception):
    """The broker answered with a problem, or closed the connection."""

    def __init__(self, problem: dict[str, Any] | None) -> None:
        self.problem = problem or {}
        super().__init__(self.problem.get("title", "connection closed by the broker"))


class Connection:
    def __init__(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter, token: str | None = None) -> None:
        self._reader, self._writer, self.token = reader, writer, token

    async def send(self, message: dict[str, Any]) -> None:
        self._writer.write((json.dumps(message, separators=(",", ":")) + "\n").encode())
        await self._writer.drain()

    async def recv(self) -> dict[str, Any] | None:
        """The next message from the broker, or None once the connection has closed."""
        try:
            line = await self._reader.readline()
        except (ConnectionError, asyncio.IncompleteReadError):
            return None
        return json.loads(line) if line else None

    async def close(self) -> None:
        self._writer.close()
        try:
            await self._writer.wait_closed()
        except (ConnectionError, OSError):
            pass

    async def hello(self, fields: dict[str, Any]) -> str:
        """Send hello and return the session id from welcome."""
        message = {"type": "hello", **fields}
        if self.token:
            message["token"] = self.token
        await self.send(message)
        reply = await self.recv()
        if reply is None or reply.get("type") != "welcome":
            raise AipError(reply)
        return reply["session"]


async def connect(
    path: str | Path | None = None, tcp: tuple[str, int] | None = None, token: str | None = None
) -> Connection:
    """Connect to a broker. Uses the default Unix socket unless ``tcp`` is given or sockets are unavailable."""
    if tcp is None and has_unix_sockets():
        reader, writer = await asyncio.open_unix_connection(str(path or default_socket_path()), limit=LINE_LIMIT)
        return Connection(reader, writer)
    host, port = tcp or DEFAULT_TCP
    reader, writer = await asyncio.open_connection(host, port, limit=LINE_LIMIT)
    return Connection(reader, writer, token or read_token())


class SourceClient:
    """Keeps the current candidate set and sends intents against it."""

    def __init__(
        self,
        conn: Connection,
        *,
        name: str,
        kind: str = "human",
        modality: str | None = None,
        max_choices: int = 8,
        reports_confidence: bool = True,
        can_confirm: bool = True,
        deltas: bool = True,
    ) -> None:
        self.conn = conn
        self._hello = {
            "role": "source",
            "name": name,
            "kind": kind,
            "max_choices": max_choices,
            "reports_confidence": reports_confidence,
            "can_confirm": can_confirm,
            "deltas": deltas,
        }
        if modality:
            self._hello["modality"] = modality
        self.session: str | None = None
        self.candidates: list[dict[str, Any]] = []
        self.rev = 0

    async def start(self) -> None:
        self.session = await self.conn.hello(self._hello)

    async def engage(self, on: bool = True) -> None:
        """Start or stop counting input. Engaging again also forces a full snapshot."""
        await self.conn.send({"type": "engage", "on": on})

    async def intent(self, ranked: list[tuple[str, float]], none: float | None = None) -> None:
        message: dict[str, Any] = {
            "type": "intent",
            "rev": self.rev,
            "ranked": [{"cid": cid, "p": p} for cid, p in ranked],
        }
        if none is not None:
            message["none"] = none
        await self.conn.send(message)

    async def select(self, cid: str) -> None:
        """A deterministic choice, as a switch makes."""
        await self.intent([(cid, 1.0)])

    async def confirm(
        self, invocation: str, answer: str, p: float = 1.0, params: dict[str, Any] | None = None
    ) -> None:
        message: dict[str, Any] = {"type": "confirm.response", "invocation": invocation, "answer": answer, "p": p}
        if params is not None:
            message["params"] = params
        await self.conn.send(message)

    async def events(self) -> AsyncIterator[dict[str, Any]]:
        """Yield every message from the broker, after applying candidate updates."""
        while (message := await self.conn.recv()) is not None:
            kind = message.get("type")
            if kind == "candidates.snapshot":
                self.candidates, self.rev = message["candidates"], message["rev"]
            elif kind == "candidates.delta":
                if message["base"] != self.rev:
                    await self.engage(True)  # out of step: ask for a full snapshot
                    continue
                self.candidates, self.rev = apply(self.candidates, message), message["rev"]
            yield message


class ProviderClient:
    """Declares actions, offers what is possible now, and runs handlers when invoked."""

    def __init__(self, conn: Connection, *, name: str, provider: str) -> None:
        self.conn = conn
        self.name, self.provider = name, provider
        self.session: str | None = None
        self._decls: dict[str, dict[str, Any]] = {}
        self._handlers: dict[str, Handler] = {}
        self._done: dict[str, dict[str, Any]] = {}  # idempotency key -> the status already sent
        self.problems: list[dict[str, Any]] = []

    def add_action(self, decl: dict[str, Any], handler: Handler) -> None:
        self._decls[decl["action"]] = decl
        self._handlers[decl["action"]] = handler

    def action(self, name: str, *, title: str, effect: str, **decl: Any) -> Callable[[Handler], Handler]:
        """Decorator form of add_action. The handler returns a list of side effects, or None."""

        def register(handler: Handler) -> Handler:
            self.add_action({"action": name, "title": title, "effect": effect, **decl}, handler)
            return handler

        return register

    async def start(self) -> None:
        self.session = await self.conn.hello({"role": "provider", "name": self.name, "provider": self.provider})
        if self._decls:
            await self.conn.send({"type": "actions.declare", "actions": list(self._decls.values())})

    async def offer(self, offers: list[dict[str, Any]]) -> None:
        """Replace the list of what this provider can do right now."""
        await self.conn.send({"type": "actions.offer", "offers": offers})

    async def run(self) -> None:
        """Serve invocations until the broker closes the connection."""
        while (message := await self.conn.recv()) is not None:
            if message.get("type") == "action.invoke":
                await self._perform(message)
            elif message.get("type") == "problem":
                self.problems.append(message)

    async def _perform(self, message: dict[str, Any]) -> None:
        key = message.get("idempotency_key", message["invocation"])
        if key in self._done:  # same request again: report the same outcome, do not repeat the work
            await self.conn.send(self._done[key])
            return
        status: dict[str, Any] = {"type": "action.status", "invocation": message["invocation"]}
        handler = self._handlers.get(message["action"])
        if handler is None:
            status["state"] = "rejected"
        else:
            await self.conn.send({**status, "state": "running"})
            try:
                effects = await handler(message.get("params", {}))
                status.update(state="completed", side_effects=effects or [])
            except Exception as exc:  # a handler failure is reported, never swallowed
                status.update(state="failed", side_effects=[{"summary": str(exc)[:200] or type(exc).__name__}])
        self._done[key] = status
        await self.conn.send(status)
