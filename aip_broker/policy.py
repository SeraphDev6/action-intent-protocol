"""Local policy: the user's own rules for how cautious the broker is.

Policy can raise an action's risk or treat it as irreversible. It can never
lower what a provider declared.
"""

import json
from fnmatch import fnmatchcase
from pathlib import Path

from pydantic import BaseModel, Field

from .gate import Stakes


class Rule(BaseModel):
    match: str = Field(..., description="Glob matched against 'provider_id/action', e.g. '*/mail.delete*'.")
    min_risk: int | None = Field(default=None, ge=0, le=3, description="Raise the action's risk to at least this.")
    irreversible: bool = Field(default=False, description="Gate the action as irreversible whatever it declares.")


class Policy(BaseModel):
    rules: list[Rule] = Field(default_factory=list, description="Applied in order; every matching rule counts.")

    def apply(self, provider_id: str, action: str, stakes: Stakes) -> Stakes:
        effect, risk = stakes.effect, stakes.risk
        for rule in self.rules:
            if fnmatchcase(f"{provider_id}/{action}", rule.match):
                if rule.min_risk is not None:
                    risk = max(risk, rule.min_risk)
                if rule.irreversible:
                    effect = "irreversible"
        return Stakes(effect, risk)

    @classmethod
    def load(cls, path: str | Path) -> "Policy":
        return cls.model_validate(json.loads(Path(path).read_text()))
