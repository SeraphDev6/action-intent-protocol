"""Newline-delimited JSON transport for the broker.

Unix domain socket by default: mode 0600, and the connecting process must run
as the same user where the platform can tell us. Localhost TCP is for
platforms without Unix sockets; it has no peer credentials, so every
connection must present the token from a file only the user can read.
"""

import asyncio
import hmac
import json
import os
import secrets
import socket
import struct
from pathlib import Path
from typing import Any

from . import messages as m
from .broker import Broker

LINE_LIMIT = 1024 * 1024
DEFAULT_TCP = ("127.0.0.1", 7421)


class StreamPeer:
    def __init__(self, writer: asyncio.StreamWriter) -> None:
        self._writer = writer

    async def send(self, message: dict[str, Any]) -> None:
        self._writer.write((json.dumps(message, separators=(",", ":")) + "\n").encode())
        await self._writer.drain()


def runtime_dir() -> Path:
    runtime = os.environ.get("XDG_RUNTIME_DIR")
    return (Path(runtime) if runtime else Path.home() / ".aip") / "aip"


def default_socket_path() -> Path:
    return runtime_dir() / "broker.sock"


def default_token_path() -> Path:
    return runtime_dir() / "token"


def has_unix_sockets() -> bool:
    return hasattr(asyncio, "start_unix_server") and hasattr(socket, "AF_UNIX") and os.name != "nt"


def write_token(path: Path | None = None) -> str:
    """Create a fresh token file readable only by the user, and return the token."""
    path = path or default_token_path()
    path.parent.mkdir(parents=True, exist_ok=True)
    token = secrets.token_urlsafe(32)
    fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
    with os.fdopen(fd, "w") as handle:
        handle.write(token)
    return token


def read_token(path: Path | None = None) -> str | None:
    path = path or default_token_path()
    try:
        return path.read_text().strip()
    except OSError:
        return None


def peer_uid(writer: asyncio.StreamWriter) -> int | None:
    """User id of the process on the other end of a Unix socket, if the platform reports it."""
    sock = writer.get_extra_info("socket")
    if sock is None:
        return None
    try:
        if hasattr(socket, "SO_PEERCRED"):  # Linux
            data = sock.getsockopt(socket.SOL_SOCKET, socket.SO_PEERCRED, struct.calcsize("3i"))
            _pid, uid, _gid = struct.unpack("3i", data)
            return uid
        if hasattr(socket, "LOCAL_PEERCRED"):  # macOS and BSD: struct xucred. Not tested on those systems.
            data = sock.getsockopt(0, socket.LOCAL_PEERCRED, 76)
            _version, uid = struct.unpack_from("2I", data)
            return uid
    except (OSError, struct.error):
        return None
    return None


async def _refuse(peer: StreamPeer, writer: asyncio.StreamWriter, title: str) -> None:
    try:
        await peer.send(m.Problem(code="unauthorized", title=title).wire())
    except (ConnectionError, OSError):
        pass
    writer.close()


async def _connection(
    broker: Broker,
    reader: asyncio.StreamReader,
    writer: asyncio.StreamWriter,
    *,
    token: str | None,
    check_uid: bool,
) -> None:
    peer = StreamPeer(writer)
    if check_uid:
        uid = peer_uid(writer)
        if uid is not None and uid != os.getuid():
            await _refuse(peer, writer, "This broker belongs to another user")
            return
    authorized = token is None
    try:
        while line := await reader.readline():
            line = line.strip()
            if not line:
                continue
            try:
                raw = json.loads(line)
            except json.JSONDecodeError:
                await peer.send(m.Problem(code="malformed_message", title="Line is not valid JSON").wire())
                continue
            if not authorized:
                offered = raw.get("token") if isinstance(raw, dict) else None
                if not (
                    isinstance(raw, dict)
                    and raw.get("type") == "hello"
                    and isinstance(offered, str)
                    and hmac.compare_digest(offered, token or "")
                ):
                    await _refuse(peer, writer, "First message must be a hello carrying the broker's token")
                    return
                authorized = True
            if not await broker.handle(peer, raw):
                break
    except (ConnectionError, asyncio.IncompleteReadError, ValueError):
        pass
    finally:
        await broker.disconnect(peer)
        writer.close()


async def serve(
    broker: Broker,
    *,
    path: Path | None = None,
    tcp: tuple[str, int] | None = None,
    token: str | None = None,
) -> asyncio.AbstractServer:
    """Start listening. TCP requires ``token``; a Unix socket checks the peer's user id."""
    if tcp is not None:
        if not token:
            raise ValueError("TCP has no peer credentials: pass the token every hello must carry")

        async def on_tcp(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
            await _connection(broker, reader, writer, token=token, check_uid=False)

        host, port = tcp
        return await asyncio.start_server(on_tcp, host, port, limit=LINE_LIMIT)

    async def on_unix(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        await _connection(broker, reader, writer, token=None, check_uid=True)

    path = path or default_socket_path()
    path.parent.mkdir(parents=True, exist_ok=True)
    os.chmod(path.parent, 0o700)
    if path.exists():
        path.unlink()
    server = await asyncio.start_unix_server(on_unix, path=str(path), limit=LINE_LIMIT)
    os.chmod(path, 0o600)
    return server
