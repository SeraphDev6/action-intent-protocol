"""Wire messages for the Action Intent Protocol, draft 00.

Every message is a JSON object with a common header. Receivers ignore
fields they do not know, so minor versions can add them.
"""

import uuid
from datetime import datetime, timezone
from typing import Annotated, Any, Literal, Union

from pydantic import BaseModel, ConfigDict, Field, TypeAdapter, model_validator

AIP_VERSION = "0.1"

Effect = Literal["safe", "reversible", "irreversible"]
SourceKind = Literal["human", "agent"]
ActionState = Literal[
    "accepted", "running", "completed", "failed", "rejected", "cancelled"
]
TERMINAL_STATES = {"completed", "failed", "rejected", "cancelled"}
ProblemCode = Literal[
    "unsupported_version",
    "malformed_message",
    "not_engaged",
    "stale_candidates",
    "unknown_candidate",
    "unknown_action",
    "unknown_invocation",
    "bad_params",
    "busy",
    "no_confirmer",
    "approval_denied",
    "approval_timeout",
    "rate_limited",
    "unauthorized",
]


def new_id() -> str:
    return uuid.uuid4().hex


def now() -> datetime:
    return datetime.now(timezone.utc)


class Message(BaseModel):
    """Common header carried by every AIP message."""

    model_config = ConfigDict(extra="ignore", populate_by_name=True)

    aip: str = Field(default=AIP_VERSION, description="Protocol version as MAJOR.MINOR.")
    id: str = Field(default_factory=new_id, description="Unique within the session.")
    session: str | None = Field(
        default=None, description="Session this message belongs to. Assigned by the broker in welcome."
    )
    ts: datetime = Field(default_factory=now, description="RFC 3339 time the message was created.")

    def wire(self) -> dict[str, Any]:
        """The JSON-ready form that goes on the socket."""
        return self.model_dump(mode="json", by_alias=True, exclude_none=True)


# --- handshake -------------------------------------------------------------


class Hello(Message):
    type: Literal["hello"] = Field(default="hello", description="Message type.")
    role: Literal["source", "provider"] = Field(..., description="Which side of the broker this peer is on.")
    name: str = Field(..., description="Display name shown to the user, such as 'Mail' or 'gaze-dwell'.")
    provider: str | None = Field(
        default=None, description="Stable provider identifier, such as 'org.example.mail'. Required for providers."
    )
    kind: SourceKind = Field(default="human", description="Whether a person or an AI agent produces the intents.")
    modality: str | None = Field(
        default=None, description="Free text for the user's own display. Never passed to providers."
    )
    max_choices: int = Field(
        default=8, ge=3, description="Most candidates the source can tell apart at once, reserved ones included."
    )
    deltas: bool = Field(
        default=False, description="Whether the source accepts candidates.delta. If false it gets full snapshots."
    )
    token: str | None = Field(
        default=None, description="Shared secret from the broker's token file. Required on TCP, ignored on a socket."
    )
    reports_confidence: bool = Field(
        default=True, description="False for deterministic sources such as a switch, whose intents carry p=1.0."
    )
    can_confirm: bool = Field(default=False, description="Whether this source can answer a confirmation request.")

    @model_validator(mode="after")
    def _provider_needs_id(self) -> "Hello":
        if self.role == "provider" and not self.provider:
            raise ValueError("a provider hello must carry 'provider'")
        return self


class Welcome(Message):
    type: Literal["welcome"] = Field(default="welcome", description="Message type.")


class Engage(Message):
    type: Literal["engage"] = Field(default="engage", description="Message type.")
    on: bool = Field(..., description="True when the user's input should count. Intents are dropped while false.")


# --- actions ---------------------------------------------------------------


class ActionDecl(BaseModel):
    """One action a provider can perform, with the stakes the gate depends on."""

    model_config = ConfigDict(extra="ignore")

    action: str = Field(..., description="Stable name, unique within the provider.")
    title: str = Field(..., description="Short label for display.")
    params: dict[str, Any] = Field(
        default_factory=lambda: {"type": "object"}, description="JSON Schema for the action's parameters."
    )
    effect: Effect = Field(
        ..., description="safe changes nothing to undo; reversible names an undo; irreversible cannot be taken back."
    )
    risk: int = Field(default=0, ge=0, le=3, description="Tier 0 to 3. Tier 2 and above always need confirmation.")
    undo: str | None = Field(default=None, description="Action that reverses this one. Required when reversible.")
    undo_ttl_s: int | None = Field(
        default=None, ge=0, description="Seconds the provider guarantees undo will work. None means no stated limit."
    )
    idempotent: bool = Field(default=False, description="Whether repeating the same invocation is harmless.")

    @model_validator(mode="after")
    def _reversible_needs_undo(self) -> "ActionDecl":
        if self.effect == "reversible" and not self.undo:
            raise ValueError(f"action '{self.action}' is reversible but names no undo")
        return self


class ActionsDeclare(Message):
    type: Literal["actions.declare"] = Field(default="actions.declare", description="Message type.")
    actions: list[ActionDecl] = Field(..., description="Actions to add or replace for this provider.")


class ActionsRetract(Message):
    type: Literal["actions.retract"] = Field(default="actions.retract", description="Message type.")
    actions: list[str] = Field(..., description="Names of declared actions to withdraw.")


class Offer(BaseModel):
    """A declared action with parameters bound: something the user could do right now."""

    model_config = ConfigDict(extra="ignore")

    action: str = Field(..., description="Name of a declared action.")
    params: dict[str, Any] = Field(default_factory=dict, description="Parameters bound from the provider's context.")
    label: str | None = Field(default=None, description="Display label. Defaults to the action's title.")
    weight: float = Field(default=0.0, ge=0.0, le=1.0, description="Provider's prior that this is wanted now.")


class ActionsOffer(Message):
    """Not in draft 00. The provider's full list of what is possible now; replaces its previous list."""

    type: Literal["actions.offer"] = Field(default="actions.offer", description="Message type.")
    offers: list[Offer] = Field(..., description="Everything this provider can do in its current context.")


# --- candidates and intents -------------------------------------------------


class Candidate(BaseModel):
    model_config = ConfigDict(populate_by_name=True)

    cid: str = Field(..., description="Candidate id. Reserved ids start with '$'.")
    label: str = Field(..., description="What the user sees.")
    from_: str | None = Field(default=None, alias="from", description="Display name of the provider offering it.")
    weight: float | None = Field(default=None, description="Prior that this candidate is wanted. Sources may ignore it.")


class CandidatesSnapshot(Message):
    type: Literal["candidates.snapshot"] = Field(default="candidates.snapshot", description="Message type.")
    rev: int = Field(..., description="Revision of this source's candidate set.")
    candidates: list[Candidate] = Field(..., description="Everything selectable now, in display order.")


class Placed(Candidate):
    at: int = Field(..., ge=0, description="Index this candidate takes in the updated set.")


class CandidatesDelta(Message):
    """A change to a source's candidate set. Remove first, then insert in ascending `at`."""

    type: Literal["candidates.delta"] = Field(default="candidates.delta", description="Message type.")
    rev: int = Field(..., description="Revision after this change is applied.")
    base: int = Field(..., description="Revision this change applies to.")
    remove: list[str] = Field(default_factory=list, description="Candidate ids to drop from the base set.")
    add: list[Placed] = Field(default_factory=list, description="Candidates to insert, each at its final index.")


class Ranked(BaseModel):
    model_config = ConfigDict(extra="ignore")

    cid: str = Field(..., description="A candidate id from the set the intent answers.")
    p: float = Field(..., ge=0.0, le=1.0, description="Probability the source assigns to this candidate.")


class Intent(Message):
    type: Literal["intent"] = Field(default="intent", description="Message type.")
    rev: int = Field(..., description="The candidate set revision this intent answers.")
    ranked: list[Ranked] = Field(..., min_length=1, description="Candidates with their probabilities.")
    none: float | None = Field(
        default=None, ge=0.0, le=1.0, description="Probability the user intends nothing at all."
    )
    evidence_ms: int | None = Field(default=None, ge=0, description="How long the source gathered signal.")

    @model_validator(mode="after")
    def _probabilities(self) -> "Intent":
        total = sum(r.p for r in self.ranked) + (self.none or 0.0)
        if total > 1.0 + 1e-6:
            raise ValueError(f"probabilities sum to {total:.3f}, which is more than 1")
        self.ranked.sort(key=lambda r: r.p, reverse=True)
        return self


# --- confirmation -----------------------------------------------------------

Answer = Literal["approve", "deny", "modify"]


class ConfirmRequest(Message):
    type: Literal["confirm.request"] = Field(default="confirm.request", description="Message type.")
    invocation: str = Field(..., description="The invocation awaiting approval.")
    summary: str = Field(..., description="Written by the broker from the declaration and bound parameters.")
    effect: Effect = Field(..., description="Effect class the broker is applying to this invocation.")
    options: list[Answer] = Field(..., description="Answers the source may give.")
    timeout_ms: int = Field(..., description="After this long with no counted answer the invocation is cancelled.")


class ConfirmResponse(Message):
    type: Literal["confirm.response"] = Field(default="confirm.response", description="Message type.")
    invocation: str = Field(..., description="The invocation being answered.")
    answer: Answer = Field(..., description="approve, deny, or modify with new parameters.")
    p: float = Field(default=1.0, ge=0.0, le=1.0, description="Source's confidence in this answer.")
    params: dict[str, Any] | None = Field(default=None, description="Replacement parameters, for modify.")


# --- execution --------------------------------------------------------------


class ActionInvoke(Message):
    """Sent to a provider. Carries nothing about who chose the action or how."""

    type: Literal["action.invoke"] = Field(default="action.invoke", description="Message type.")
    invocation: str = Field(..., description="Identifier the provider echoes in action.status.")
    action: str = Field(..., description="Declared action to perform.")
    params: dict[str, Any] = Field(..., description="Bound parameters.")
    idempotency_key: str = Field(..., description="Same key means the same request; never performed twice.")


class UndoRef(BaseModel):
    model_config = ConfigDict(extra="ignore")

    action: str = Field(..., description="Declared action that reverses the side effect.")
    params: dict[str, Any] = Field(default_factory=dict, description="Parameters for the undo.")


class SideEffect(BaseModel):
    model_config = ConfigDict(extra="ignore")

    summary: str = Field(..., description="What changed, in words the user can read.")
    undo: UndoRef | None = Field(default=None, description="How to reverse it, if it can be reversed.")


class ActionStatus(Message):
    type: Literal["action.status"] = Field(default="action.status", description="Message type.")
    invocation: str = Field(..., description="The invocation this reports on.")
    state: ActionState = Field(..., description="Lifecycle state.")
    side_effects: list[SideEffect] = Field(default_factory=list, description="What changed. Sent with terminal states.")


class Problem(Message):
    type: Literal["problem"] = Field(default="problem", description="Message type.")
    re: str | None = Field(default=None, description="Id of the message this problem answers.")
    code: ProblemCode = Field(..., description="Stable machine-readable code.")
    title: str = Field(..., description="Short human-readable summary.")
    detail: str | None = Field(default=None, description="Specifics for this occurrence.")


Inbound = Annotated[
    Union[Hello, Engage, ActionsDeclare, ActionsRetract, ActionsOffer, Intent, ConfirmResponse, ActionStatus],
    Field(discriminator="type"),
]
_inbound = TypeAdapter(Inbound)


def parse_inbound(raw: dict[str, Any]) -> Message:
    """Validate a message a peer sent to the broker."""
    return _inbound.validate_python(raw)
