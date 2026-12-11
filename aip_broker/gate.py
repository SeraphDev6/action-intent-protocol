"""The gate: decide whether an intent leads to acting, asking, or waiting.

A pure function of how sure the source is and what the action would cost
if the guess is wrong. Every number here is a placeholder from draft 00,
to be tuned from trials with real users.
"""

from dataclasses import dataclass
from enum import Enum


class Outcome(str, Enum):
    ACT = "act"
    ASK = "ask"
    WAIT = "wait"


@dataclass(frozen=True)
class Stakes:
    effect: str  # safe | reversible | irreversible
    risk: int  # 0..3


@dataclass(frozen=True)
class Thresholds:
    safe_act: float = 0.6
    reversible_act: float = 0.8
    reversible_margin: float = 0.3
    ask_floor: float = 0.5
    approve_min: float = 0.9
    deny_min: float = 0.5
    # Highest p accepted from a source of kind "agent". 1.0 means no cap.
    agent_p_cap: float = 1.0


def decide(
    top_p: float,
    runner_up_p: float,
    none_p: float | None,
    stakes: Stakes,
    t: Thresholds = Thresholds(),
) -> Outcome:
    # If "nothing" is at least as likely as the best candidate, keep listening.
    if none_p is not None and none_p >= top_p:
        return Outcome.WAIT

    if stakes.effect == "irreversible" or stakes.risk >= 2:
        return Outcome.ASK if top_p >= t.ask_floor else Outcome.WAIT

    if stakes.effect == "safe":
        return Outcome.ACT if top_p >= t.safe_act else Outcome.WAIT

    # reversible, risk 0 or 1
    if top_p >= t.reversible_act and (top_p - runner_up_p) >= t.reversible_margin:
        return Outcome.ACT
    return Outcome.ASK if top_p >= t.ask_floor else Outcome.WAIT
