"""Bridge an MCP server into AIP as an action provider.

Every MCP tool becomes a declared action. That gives a broker a catalog of
real actions without any application adopting AIP.

Stakes come from the tool's annotations, read conservatively:

- ``readOnlyHint: true``  -> safe, risk 0. May run without asking.
- anything else           -> irreversible, so the broker always asks first.
  Risk 2 unless the tool says ``destructiveHint: false``, then risk 1.

MCP has no notion of undo, so no bridged tool is ever ``reversible``. The
hints are the server's own claims; raise them with broker policy if a server
is not trusted.

Written against MCP Python SDK 2.x.
"""

from typing import Any

from aip_client import ProviderClient

__all__ = ["bridge", "declaration", "offers", "stakes"]


def stakes(tool: Any) -> dict[str, Any]:
    ann = tool.annotations
    if ann is not None and ann.read_only_hint:
        return {"effect": "safe", "risk": 0}
    destructive = True if ann is None or ann.destructive_hint is None else ann.destructive_hint
    return {"effect": "irreversible", "risk": 2 if destructive else 1}


def _title(tool: Any) -> str:
    ann = tool.annotations
    return tool.title or (ann.title if ann is not None else None) or tool.name.replace("_", " ").capitalize()


def declaration(tool: Any) -> dict[str, Any]:
    ann = tool.annotations
    return {
        "action": tool.name,
        "title": _title(tool),
        "params": tool.input_schema or {"type": "object"},
        "idempotent": bool(ann is not None and ann.idempotent_hint),
        **stakes(tool),
    }


def offers(tools: list[Any], presets: list[dict[str, Any]] | None = None) -> list[dict[str, Any]]:
    """Tools that need no arguments are offered as they are. Tools that need
    arguments appear only through presets, which bind the arguments ahead of time."""
    out: list[dict[str, Any]] = []
    for tool in tools:
        if not (tool.input_schema or {}).get("required"):
            out.append({"action": tool.name})
    for preset in presets or []:
        offer: dict[str, Any] = {"action": preset["tool"], "params": preset.get("params", {})}
        if preset.get("label"):
            offer["label"] = preset["label"]
        if "weight" in preset:
            offer["weight"] = preset["weight"]
        out.append(offer)
    return out


def _summary(result: Any, fallback: str) -> str:
    for block in result.content or []:
        text = getattr(block, "text", None)
        if text:
            return text.strip().splitlines()[0][:160]
    return fallback


async def bridge(mcp_client: Any, provider: ProviderClient, presets: list[dict[str, Any]] | None = None) -> None:
    """Declare the MCP server's tools to the broker and serve invocations until disconnected."""
    tools = (await mcp_client.list_tools()).tools

    def handler_for(tool: Any):
        async def handler(params: dict[str, Any]) -> list[dict[str, Any]]:
            result = await mcp_client.call_tool(tool.name, params)
            summary = _summary(result, f"{_title(tool)} done")
            if result.is_error:
                raise RuntimeError(summary)
            return [{"summary": summary}]

        return handler

    for tool in tools:
        provider.add_action(declaration(tool), handler_for(tool))
    await provider.start()
    await provider.offer(offers(tools, presets))
    await provider.run()
