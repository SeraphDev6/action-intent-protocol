"""The AIP broker: the only peer that sees both sources and providers.

The Broker class is transport-agnostic. Anything with an async ``send(dict)``
can be a peer, so the same core runs behind a Unix socket, localhost TCP, or
an in-memory test harness.
"""

import asyncio
import hashlib
import json
import math
import time
from dataclasses import dataclass, field
from typing import Any, Callable, Protocol

from jsonschema import Draft202012Validator
from jsonschema.exceptions import SchemaError
from pydantic import ValidationError

from . import messages as m
from .delta import diff
from .gate import Outcome, Stakes, Thresholds, decide
from .policy import Policy

MORE = "$more"
MENU = "$menu"
BACK = "$back"
UNDO = "$undo"
REDO = "$redo"
DISENGAGE = "$disengage"
NAVIGATION = (MORE, MENU, BACK, DISENGAGE)

# Undo, redo and stop are shown inline only when that still leaves this many
# slots for real candidates. Otherwise they sit one selection away, behind $menu.
INLINE_MIN_ROOM = 4


class Peer(Protocol):
    async def send(self, message: dict[str, Any]) -> None: ...


@dataclass
class Bound:
    """A candidate as the broker knows it: what the source sees plus what it would invoke."""

    cid: str
    label: str
    provider_id: str | None = None
    action: str | None = None
    params: dict[str, Any] = field(default_factory=dict)
    weight: float | None = None
    from_name: str | None = None


@dataclass
class Source:
    peer: Peer
    session: str
    name: str
    kind: str
    max_choices: int
    can_confirm: bool
    deltas: bool = False
    engaged: bool = False
    rev: int = 0
    view: str = "main"  # "main" or "system"
    page: int = 0
    current: dict[str, Bound] = field(default_factory=dict)
    last_sent: list[dict[str, Any]] | None = None


@dataclass
class Provider:
    peer: Peer
    session: str
    provider_id: str
    name: str
    actions: dict[str, m.ActionDecl] = field(default_factory=dict)
    offers: list[m.Offer] = field(default_factory=list)
    # Set false when this provider fails an undo it promised. Its reversible
    # actions are then gated as irreversible for the rest of the session.
    reversibility_trusted: bool = True


@dataclass
class LogEntry:
    """One step in the undo log or the redo log."""

    provider_id: str
    action: str
    params: dict[str, Any]
    summary: str
    expires_at: float | None = None
    # For undo entries: the original action and parameters, so it can be redone.
    redo: tuple[str, dict[str, Any]] | None = None


@dataclass
class Invocation:
    id: str
    provider_id: str
    action: str
    params: dict[str, Any]
    origin: str  # session of the source whose intent started this
    effect: str  # the effect class the gate applied
    summary: str
    kind: str = "normal"  # normal | undo | redo
    entry: LogEntry | None = None  # the log entry an undo or redo consumed
    state: str = "new"


@dataclass
class Pending:
    inv: Invocation
    confirmer: str  # session of the human source asked to confirm
    timer: asyncio.Task


def _paged(items: list[Bound], fixed: list[Bound], limit: int, page: int) -> tuple[list[Bound], int]:
    room = limit - len(fixed)
    if len(items) <= room:
        return items + fixed, 0
    room -= 1  # one slot goes to $more
    pages = math.ceil(len(items) / room)
    page %= pages
    return items[page * room : (page + 1) * room] + [Bound(cid=MORE, label="More")] + fixed, page


class Broker:
    def __init__(
        self,
        thresholds: Thresholds = Thresholds(),
        confirm_timeout_ms: int = 20_000,
        clock: Callable[[], float] = time.monotonic,
        policy: Policy | None = None,
        rate_per_s: float | None = 50.0,
        burst: int = 100,
    ) -> None:
        self.t = thresholds
        self.confirm_timeout_ms = confirm_timeout_ms
        self.policy = policy or Policy()
        self.rate_per_s = rate_per_s
        self.burst = burst
        self._clock = clock
        self._sources: dict[str, Source] = {}
        self._providers: dict[str, Provider] = {}
        self._roles: dict[int, tuple[str, str]] = {}  # id(peer) -> (role, key)
        self._buckets: dict[int, list[float]] = {}  # id(peer) -> [tokens, last refill]
        self._pending: dict[str, Pending] = {}
        self._running: dict[str, Invocation] = {}
        self._undo: list[LogEntry] = []
        self._redo: list[LogEntry] = []
        self._counter = 0

    # --- entry points -------------------------------------------------------

    async def handle(self, peer: Peer, raw: Any) -> bool:
        """Process one inbound message. Returns False when the connection should close."""
        if not isinstance(raw, dict):
            await self._problem(peer, None, "malformed_message", "Message is not a JSON object")
            return True
        re = raw.get("id") if isinstance(raw.get("id"), str) else None

        if not self._allow(peer):
            await self._problem(peer, re, "rate_limited", "Too many messages; this one was dropped")
            return True

        major = str(raw.get("aip", m.AIP_VERSION)).split(".")[0]
        if major != m.AIP_VERSION.split(".")[0]:
            await self._problem(
                peer, re, "unsupported_version", "Major version not supported", f"Broker speaks {m.AIP_VERSION}"
            )
            return False

        try:
            msg = m.parse_inbound(raw)
        except ValidationError as exc:
            first = exc.errors()[0]
            where = ".".join(str(part) for part in first.get("loc", ()))
            await self._problem(
                peer, re, "malformed_message", "Message failed validation", f"{where}: {first.get('msg')}"
            )
            return True

        if isinstance(msg, m.Hello):
            await self._on_hello(peer, msg)
            return True

        role = self._roles.get(id(peer))
        if role is None:
            await self._problem(peer, re, "malformed_message", "Say hello first")
            return True
        kind, key = role

        if kind == "source":
            src = self._sources[key]
            if isinstance(msg, m.Engage):
                await self._on_engage(src, msg)
            elif isinstance(msg, m.Intent):
                await self._on_intent(src, msg)
            elif isinstance(msg, m.ConfirmResponse):
                await self._on_confirm(src, msg)
            else:
                await self._problem(peer, re, "malformed_message", f"A source cannot send {msg.type}")
        else:
            prov = self._providers[key]
            if isinstance(msg, m.ActionsDeclare):
                await self._on_declare(prov, msg)
            elif isinstance(msg, m.ActionsRetract):
                await self._on_retract(prov, msg)
            elif isinstance(msg, m.ActionsOffer):
                await self._on_offer(prov, msg)
            elif isinstance(msg, m.ActionStatus):
                await self._on_status(prov, msg)
            else:
                await self._problem(peer, re, "malformed_message", f"A provider cannot send {msg.type}")
        return True

    async def disconnect(self, peer: Peer) -> None:
        self._buckets.pop(id(peer), None)
        role = self._roles.pop(id(peer), None)
        if role is None:
            return
        kind, key = role
        if kind == "source":
            src = self._sources.pop(key, None)
            if src is None:
                return
            for inv_id, pend in list(self._pending.items()):
                if key in (pend.inv.origin, pend.confirmer):
                    await self._cancel_pending(inv_id, "approval_denied", "A source in this confirmation disconnected")
        else:
            prov = self._providers.pop(key, None)
            if prov is None:
                return
            self._undo = [e for e in self._undo if e.provider_id != key]
            self._redo = [e for e in self._redo if e.provider_id != key]
            for inv_id, pend in list(self._pending.items()):
                if pend.inv.provider_id == key:
                    await self._cancel_pending(inv_id, "unknown_action", "The provider disconnected")
            for inv_id, inv in list(self._running.items()):
                if inv.provider_id == key:
                    del self._running[inv_id]
                    await self._tell_origin(inv, "failed", [])
            await self._refresh()

    def _allow(self, peer: Peer) -> bool:
        """Token bucket per connection."""
        if self.rate_per_s is None:
            return True
        now = self._clock()
        bucket = self._buckets.setdefault(id(peer), [float(self.burst), now])
        bucket[0] = min(float(self.burst), bucket[0] + (now - bucket[1]) * self.rate_per_s)
        bucket[1] = now
        if bucket[0] < 1.0:
            return False
        bucket[0] -= 1.0
        return True

    # --- handshake ----------------------------------------------------------

    async def _on_hello(self, peer: Peer, msg: m.Hello) -> None:
        if id(peer) in self._roles:
            await self._problem(peer, msg.id, "malformed_message", "This connection already said hello")
            return
        self._counter += 1
        session = f"s-{self._counter}"
        if msg.role == "source":
            self._sources[session] = Source(
                peer=peer,
                session=session,
                name=msg.name,
                kind=msg.kind,
                max_choices=msg.max_choices,
                can_confirm=msg.can_confirm,
                deltas=msg.deltas,
            )
            self._roles[id(peer)] = ("source", session)
        else:
            assert msg.provider is not None
            if msg.provider in self._providers:
                await self._problem(peer, msg.id, "malformed_message", "That provider id is already connected")
                return
            self._providers[msg.provider] = Provider(
                peer=peer, session=session, provider_id=msg.provider, name=msg.name
            )
            self._roles[id(peer)] = ("provider", msg.provider)
        await self._send(peer, m.Welcome(session=session))

    async def _on_engage(self, src: Source, msg: m.Engage) -> None:
        src.engaged = msg.on
        if msg.on:
            src.view, src.page, src.last_sent = "main", 0, None
            await self._publish(src, force=True)
        else:
            await self._drop_pending_from(src)

    # --- providers ----------------------------------------------------------

    async def _on_declare(self, prov: Provider, msg: m.ActionsDeclare) -> None:
        for decl in msg.actions:
            try:
                Draft202012Validator.check_schema(decl.params)
            except SchemaError as exc:
                await self._problem(
                    prov.peer, msg.id, "bad_params", f"Schema for '{decl.action}' is not valid", exc.message
                )
                return
        for decl in msg.actions:
            prov.actions[decl.action] = decl
        await self._refresh()

    async def _on_retract(self, prov: Provider, msg: m.ActionsRetract) -> None:
        for name in msg.actions:
            prov.actions.pop(name, None)
        prov.offers = [o for o in prov.offers if o.action in prov.actions]
        await self._refresh()

    async def _on_offer(self, prov: Provider, msg: m.ActionsOffer) -> None:
        for offer in msg.offers:
            decl = prov.actions.get(offer.action)
            if decl is None:
                await self._problem(prov.peer, msg.id, "unknown_action", f"'{offer.action}' was not declared")
                return
            error = _schema_error(decl, offer.params)
            if error:
                await self._problem(prov.peer, msg.id, "bad_params", f"Offer for '{offer.action}' is not valid", error)
                return
        prov.offers = list(msg.offers)
        await self._refresh()

    # --- candidate sets -----------------------------------------------------

    def _bounds(self) -> list[Bound]:
        seen: dict[str, Bound] = {}
        for prov in self._providers.values():
            for offer in prov.offers:
                decl = prov.actions.get(offer.action)
                if decl is None:
                    continue
                key = json.dumps([prov.provider_id, offer.action, offer.params], sort_keys=True)
                # The cid is derived from what the candidate does, so it stays the
                # same across revisions for as long as the candidate is on offer.
                cid = "c" + hashlib.sha1(key.encode()).hexdigest()[:6]
                seen.setdefault(
                    cid,
                    Bound(
                        cid=cid,
                        label=offer.label or decl.title,
                        provider_id=prov.provider_id,
                        action=offer.action,
                        params=offer.params,
                        weight=offer.weight,
                        from_name=prov.name,
                    ),
                )
        return sorted(seen.values(), key=lambda b: (-(b.weight or 0.0), b.provider_id or "", b.action or "", b.cid))

    def _live_undo(self) -> LogEntry | None:
        now = self._clock()
        self._undo = [e for e in self._undo if e.expires_at is None or e.expires_at > now]
        return self._undo[-1] if self._undo else None

    def _live_redo(self) -> LogEntry | None:
        self._redo = [
            e
            for e in self._redo
            if e.provider_id in self._providers and e.action in self._providers[e.provider_id].actions
        ]
        return self._redo[-1] if self._redo else None

    def _system_items(self) -> list[Bound]:
        items: list[Bound] = []
        undo = self._live_undo()
        if undo is not None:
            items.append(Bound(cid=UNDO, label=f"Undo: {undo.summary}"))
        redo = self._live_redo()
        if redo is not None:
            items.append(
                Bound(cid=REDO, label=f"Redo: {redo.summary}", provider_id=redo.provider_id, action=redo.action,
                      params=redo.params)
            )
        items.append(Bound(cid=DISENGAGE, label="Stop listening"))
        return items

    def _layout(self, src: Source) -> list[Bound]:
        system = self._system_items()
        if src.view == "system":
            shown, src.page = _paged(system, [Bound(cid=BACK, label="Back")], src.max_choices, src.page)
            return shown
        inline = src.max_choices - len(system) >= INLINE_MIN_ROOM
        fixed = system if inline else [Bound(cid=MENU, label="Menu")]
        shown, src.page = _paged(self._bounds(), fixed, src.max_choices, src.page)
        return shown

    @staticmethod
    def _wire(layout: list[Bound]) -> tuple[list[m.Candidate], list[dict[str, Any]]]:
        candidates = [m.Candidate(cid=b.cid, label=b.label, from_=b.from_name, weight=b.weight) for b in layout]
        return candidates, [c.model_dump(by_alias=True, exclude_none=True) for c in candidates]

    async def _publish(self, src: Source, force: bool = False) -> None:
        layout = self._layout(src)
        candidates, wire = self._wire(layout)
        if not force and wire == src.last_sent:
            return
        previous = src.last_sent
        src.rev += 1
        src.current = {b.cid: b for b in layout}
        src.last_sent = wire
        if src.deltas and previous is not None:
            change = diff(previous, wire)
            if change is not None and len(change[0]) + len(change[1]) < len(wire):
                remove, add = change
                await self._send(
                    src.peer,
                    m.CandidatesDelta(
                        session=src.session,
                        rev=src.rev,
                        base=src.rev - 1,
                        remove=remove,
                        add=[m.Placed.model_validate(item) for item in add],
                    ),
                )
                return
        await self._send(src.peer, m.CandidatesSnapshot(session=src.session, rev=src.rev, candidates=candidates))

    async def _resend(self, src: Source) -> None:
        candidates, _ = self._wire(list(src.current.values()))
        await self._send(src.peer, m.CandidatesSnapshot(session=src.session, rev=src.rev, candidates=candidates))

    async def _refresh(self) -> None:
        for src in list(self._sources.values()):
            if src.engaged:
                await self._publish(src)

    # --- intents and the gate -----------------------------------------------

    def _stakes(self, bound: Bound) -> Stakes:
        if bound.cid in NAVIGATION:
            return Stakes("safe", 0)
        if bound.cid == UNDO:
            return Stakes("reversible", 0)
        prov = self._providers[bound.provider_id]  # type: ignore[index]
        decl = prov.actions[bound.action]  # type: ignore[index]
        effect = decl.effect
        if effect == "reversible" and not prov.reversibility_trusted:
            effect = "irreversible"
        return self.policy.apply(prov.provider_id, decl.action, Stakes(effect, decl.risk))

    async def _on_intent(self, src: Source, msg: m.Intent) -> None:
        if not src.engaged:
            await self._problem(src.peer, msg.id, "not_engaged", "Intent dropped: the source is not engaged")
            return
        if msg.rev != src.rev:
            await self._problem(
                src.peer, msg.id, "stale_candidates", "Intent answers an old candidate set", f"Current rev is {src.rev}"
            )
            await self._resend(src)
            return
        for ranked in msg.ranked:
            if ranked.cid not in src.current:
                await self._problem(src.peer, msg.id, "unknown_candidate", f"'{ranked.cid}' is not in rev {src.rev}")
                return
        if any(p.inv.origin == src.session for p in self._pending.values()):
            await self._problem(src.peer, msg.id, "busy", "A confirmation for this source is still open")
            return

        cap = self.t.agent_p_cap if src.kind == "agent" else 1.0
        top_p = min(msg.ranked[0].p, cap)
        runner_up = min(msg.ranked[1].p, cap) if len(msg.ranked) > 1 else 0.0
        bound = src.current[msg.ranked[0].cid]
        stakes = self._stakes(bound)
        outcome = decide(top_p, runner_up, msg.none, stakes, self.t)
        if outcome is Outcome.WAIT:
            return

        if bound.cid == DISENGAGE:
            src.engaged, src.view, src.page, src.last_sent = False, "main", 0, None
            return
        if bound.cid in (MORE, MENU, BACK):
            if bound.cid == MORE:
                src.page += 1
            else:
                src.view, src.page = ("system" if bound.cid == MENU else "main"), 0
            await self._publish(src, force=True)
            return

        if bound.cid == UNDO:
            entry = self._live_undo()
            if entry is None:
                await self._publish(src, force=True)
                return
            # Take the entry out of the log now so it cannot be selected twice.
            # It goes back if a confirmation for it is denied or times out.
            self._undo.remove(entry)
            inv = Invocation(
                id=m.new_id(),
                provider_id=entry.provider_id,
                action=entry.action,
                params=entry.params,
                origin=src.session,
                effect="reversible",
                summary=f"Undo: {entry.summary}",
                kind="undo",
                entry=entry,
            )
        else:
            inv = Invocation(
                id=m.new_id(),
                provider_id=bound.provider_id,  # type: ignore[arg-type]
                action=bound.action,  # type: ignore[arg-type]
                params=bound.params,
                origin=src.session,
                effect=stakes.effect,
                summary=self._summary(bound.provider_id, bound.action, bound.params),  # type: ignore[arg-type]
            )
            if bound.cid == REDO:
                entry = self._live_redo()
                if entry is not None:
                    self._redo.remove(entry)
                    inv.kind, inv.entry = "redo", entry

        # The decision consumes this revision. Any further intent against it is
        # stale, so growing evidence can never trigger the same action twice.
        src.view, src.page = "main", 0
        await self._publish(src, force=True)

        if outcome is Outcome.ACT:
            await self._invoke(inv)
        else:
            await self._ask(src, inv)

    def _summary(self, provider_id: str, action: str, params: dict[str, Any]) -> str:
        """Written by the broker from the declaration; never provider-supplied free text."""
        prov = self._providers[provider_id]
        decl = prov.actions[action]
        text = f"{prov.name}: {decl.title}"
        if params:
            text += " (" + ", ".join(f"{k}={v}" for k, v in sorted(params.items())) + ")"
        return text

    # --- confirmation -------------------------------------------------------

    def _confirmer_for(self, origin: Source) -> Source | None:
        if origin.kind == "human" and origin.can_confirm:
            return origin
        # An agent never confirms its own intent: route to a human in the session.
        for other in self._sources.values():
            if other.kind == "human" and other.can_confirm:
                return other
        return None

    async def _ask(self, origin: Source, inv: Invocation) -> None:
        confirmer = self._confirmer_for(origin)
        if confirmer is None:
            inv.state = "cancelled"
            self._return_entry(inv)
            await self._problem(
                origin.peer, None, "no_confirmer", "No human source can confirm this", f"invocation {inv.id}"
            )
            await self._refresh()
            return
        inv.state = "pending_approval"
        timer = asyncio.create_task(self._expire(inv.id))
        self._pending[inv.id] = Pending(inv=inv, confirmer=confirmer.session, timer=timer)
        await self._send(
            confirmer.peer,
            m.ConfirmRequest(
                session=confirmer.session,
                invocation=inv.id,
                summary=inv.summary,
                effect=inv.effect,  # type: ignore[arg-type]
                options=["approve", "deny"] if inv.kind == "undo" else ["approve", "deny", "modify"],
                timeout_ms=self.confirm_timeout_ms,
            ),
        )

    async def _expire(self, inv_id: str) -> None:
        await asyncio.sleep(self.confirm_timeout_ms / 1000)
        # Silence is never consent.
        await self._cancel_pending(inv_id, "approval_timeout", "Confirmation expired with no counted answer")

    def _return_entry(self, inv: Invocation) -> None:
        """Put back the log entry an undo or redo took, when it did not run."""
        if inv.entry is None or inv.provider_id not in self._providers:
            return
        (self._undo if inv.kind == "undo" else self._redo).append(inv.entry)

    async def _cancel_pending(self, inv_id: str, code: str, title: str) -> None:
        pend = self._pending.pop(inv_id, None)
        if pend is None:
            return
        if pend.timer is not asyncio.current_task():
            pend.timer.cancel()
        pend.inv.state = "cancelled"
        for session in {pend.inv.origin, pend.confirmer}:
            src = self._sources.get(session)
            if src is not None:
                await self._problem(src.peer, None, code, title, f"invocation {inv_id}")
        if pend.inv.entry is not None:
            self._return_entry(pend.inv)
            await self._refresh()

    async def _drop_pending_from(self, src: Source) -> None:
        for inv_id, pend in list(self._pending.items()):
            if pend.inv.origin == src.session:
                await self._cancel_pending(inv_id, "approval_denied", "The source disengaged")

    async def _on_confirm(self, src: Source, msg: m.ConfirmResponse) -> None:
        pend = self._pending.get(msg.invocation)
        if pend is None:
            await self._problem(src.peer, msg.id, "unknown_invocation", "No confirmation is open for that invocation")
            return
        if src.session != pend.confirmer or src.kind != "human":
            await self._problem(src.peer, msg.id, "approval_denied", "This source may not answer that confirmation")
            return

        if msg.answer == "deny":
            if msg.p >= self.t.deny_min:
                await self._cancel_pending(msg.invocation, "approval_denied", "Denied")
            return

        # approve and modify share the higher bar: a wrong approve may be permanent.
        if msg.p < self.t.approve_min:
            return

        if msg.answer == "approve":
            del self._pending[msg.invocation]
            pend.timer.cancel()
            await self._invoke(pend.inv)
            return

        # modify: new parameters make a new invocation, which is asked about again.
        old = pend.inv
        prov = self._providers.get(old.provider_id)
        decl = prov.actions.get(old.action) if prov else None
        if old.kind != "normal" or decl is None or msg.params is None:
            await self._problem(src.peer, msg.id, "bad_params", "This invocation cannot be modified")
            return
        error = _schema_error(decl, msg.params)
        if error:
            await self._problem(src.peer, msg.id, "bad_params", "Modified parameters are not valid", error)
            return
        del self._pending[msg.invocation]
        pend.timer.cancel()
        old.state = "cancelled"
        origin = self._sources.get(old.origin)
        if origin is None:
            return
        await self._ask(
            origin,
            Invocation(
                id=m.new_id(),
                provider_id=old.provider_id,
                action=old.action,
                params=msg.params,
                origin=old.origin,
                effect=old.effect,
                summary=self._summary(old.provider_id, old.action, msg.params),
            ),
        )

    # --- execution, undo and redo -------------------------------------------

    async def _invoke(self, inv: Invocation) -> None:
        prov = self._providers.get(inv.provider_id)
        if prov is None or inv.action not in prov.actions:
            inv.state = "rejected"
            if inv.kind == "undo" and prov is not None:
                prov.reversibility_trusted = False
            origin = self._sources.get(inv.origin)
            if origin is not None:
                await self._problem(origin.peer, None, "unknown_action", f"'{inv.action}' is not available")
            return
        inv.state = "invoked"
        self._running[inv.id] = inv
        await self._send(
            prov.peer,
            m.ActionInvoke(
                session=prov.session,
                invocation=inv.id,
                action=inv.action,
                params=inv.params,
                idempotency_key=inv.id,
            ),
        )

    async def _on_status(self, prov: Provider, msg: m.ActionStatus) -> None:
        inv = self._running.get(msg.invocation)
        if inv is None or inv.provider_id != prov.provider_id:
            await self._problem(prov.peer, msg.id, "unknown_invocation", "No such running invocation")
            return
        inv.state = msg.state
        terminal = msg.state in m.TERMINAL_STATES
        if terminal:
            del self._running[inv.id]
            if msg.state == "completed":
                self._record(prov, inv, msg)
            elif inv.kind == "undo" and msg.state in ("failed", "rejected"):
                prov.reversibility_trusted = False
        await self._tell_origin(inv, msg.state, [se.summary for se in msg.side_effects])
        if terminal:
            await self._refresh()

    def _record(self, prov: Provider, inv: Invocation, msg: m.ActionStatus) -> None:
        """Update the undo and redo logs after an invocation completes."""
        if inv.kind == "undo":
            if inv.entry is not None and inv.entry.redo is not None:
                action, params = inv.entry.redo
                decl = prov.actions.get(action)
                self._redo.append(LogEntry(prov.provider_id, action, params, decl.title if decl else action))
            return
        if inv.kind == "normal" and inv.effect != "safe":
            self._redo.clear()  # a new change makes the old redo history meaningless
        if inv.effect != "reversible":
            return
        decl = prov.actions.get(inv.action)
        ttl = decl.undo_ttl_s if decl else None
        expires = None if ttl is None else self._clock() + ttl
        entries = [
            LogEntry(prov.provider_id, se.undo.action, se.undo.params, se.summary, expires)
            for se in msg.side_effects
            if se.undo is not None
        ]
        if not entries and decl is not None and decl.undo:
            entries = [LogEntry(prov.provider_id, decl.undo, inv.params, decl.title, expires)]
        if len(entries) == 1:
            entries[0].redo = (inv.action, inv.params)
        self._undo.extend(entries)

    async def _tell_origin(self, inv: Invocation, state: str, summaries: list[str]) -> None:
        """Forward the outcome to the source that asked, without undo parameters."""
        origin = self._sources.get(inv.origin)
        if origin is None:
            return
        await self._send(
            origin.peer,
            m.ActionStatus(
                session=origin.session,
                invocation=inv.id,
                state=state,  # type: ignore[arg-type]
                side_effects=[m.SideEffect(summary=s) for s in summaries],
            ),
        )

    # --- plumbing -----------------------------------------------------------

    async def _send(self, peer: Peer, msg: m.Message) -> None:
        try:
            await peer.send(msg.wire())
        except (ConnectionError, OSError):
            pass  # the read loop will notice the dead connection and disconnect it

    async def _problem(
        self, peer: Peer, re: str | None, code: str, title: str, detail: str | None = None
    ) -> None:
        await self._send(peer, m.Problem(re=re, code=code, title=title, detail=detail))  # type: ignore[arg-type]


def _schema_error(decl: m.ActionDecl, params: dict[str, Any]) -> str | None:
    errors = sorted(Draft202012Validator(decl.params).iter_errors(params), key=lambda e: list(e.path))
    return errors[0].message if errors else None
