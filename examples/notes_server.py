"""A tiny MCP server used by the tests and the walkthrough: notes kept in a JSON file.

Run through the adapter:  python -m aip_mcp examples/notes.json
"""

import json
import os
from pathlib import Path

from mcp.server.mcpserver import MCPServer
from mcp.types import ToolAnnotations

STORE = Path(os.environ.get("NOTES_FILE", Path.home() / ".aip" / "notes.json"))


def _load() -> list[str]:
    try:
        return json.loads(STORE.read_text())
    except (OSError, ValueError):
        return []


def _save(notes: list[str]) -> None:
    STORE.parent.mkdir(parents=True, exist_ok=True)
    STORE.write_text(json.dumps(notes))


server = MCPServer("notes")


@server.tool(title="Read notes", annotations=ToolAnnotations(read_only_hint=True))
def read_notes() -> str:
    notes = _load()
    return "; ".join(notes) if notes else "No notes yet"


@server.tool(title="Add note", annotations=ToolAnnotations(destructive_hint=False))
def add_note(text: str) -> str:
    notes = _load()
    notes.append(text)
    _save(notes)
    return f"Added: {text}"


@server.tool(title="Clear all notes")
def clear_notes() -> str:
    count = len(_load())
    _save([])
    return f"Cleared {count} notes"


if __name__ == "__main__":
    server.run()
