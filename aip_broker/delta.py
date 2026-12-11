"""Candidate set deltas: compute one on the broker, apply one on a source."""

from typing import Any

Candidates = list[dict[str, Any]]


def diff(old: Candidates, new: Candidates) -> tuple[list[str], Candidates] | None:
    """Return (remove, add) that turns ``old`` into ``new``.

    Returns None when candidates that stay would have to change order, which a
    delta cannot express. The caller sends a full snapshot instead.
    """
    new_by_cid = {c["cid"]: c for c in new}
    kept = [c["cid"] for c in old if new_by_cid.get(c["cid"]) == c]
    kept_set = set(kept)
    if [c["cid"] for c in new if c["cid"] in kept_set] != kept:
        return None
    remove = [c["cid"] for c in old if c["cid"] not in kept_set]
    add = [{**c, "at": i} for i, c in enumerate(new) if c["cid"] not in kept_set]
    return remove, add


def apply(candidates: Candidates, delta: dict[str, Any]) -> Candidates:
    """Apply a candidates.delta message to the set a source currently holds."""
    gone = set(delta.get("remove", []))
    out = [c for c in candidates if c["cid"] not in gone]
    for item in sorted(delta.get("add", []), key=lambda a: a["at"]):
        out.insert(item["at"], {k: v for k, v in item.items() if k != "at"})
    return out
