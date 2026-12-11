"""Run the broker: ``python -m aip_broker [--socket PATH | --tcp HOST:PORT]``."""

import argparse
import asyncio
from pathlib import Path

from .broker import Broker
from .policy import Policy
from .server import DEFAULT_TCP, default_socket_path, default_token_path, has_unix_sockets, serve, write_token


def _host_port(text: str) -> tuple[str, int]:
    host, _, port = text.rpartition(":")
    return host or DEFAULT_TCP[0], int(port)


async def _run(args: argparse.Namespace) -> None:
    broker = Broker(
        confirm_timeout_ms=args.confirm_timeout_ms,
        policy=Policy.load(args.policy) if args.policy else None,
        rate_per_s=args.rate or None,
    )
    use_tcp = args.tcp or (None if has_unix_sockets() else f"{DEFAULT_TCP[0]}:{DEFAULT_TCP[1]}")
    if use_tcp:
        host, port = _host_port(use_tcp)
        token_path = Path(args.token_file) if args.token_file else default_token_path()
        server = await serve(broker, tcp=(host, port), token=write_token(token_path))
        where = f"tcp {host}:{port} (token in {token_path})"
    else:
        path = Path(args.socket) if args.socket else default_socket_path()
        server = await serve(broker, path=path)
        where = f"socket {path}"
    print(f"aip-broker listening on {where}", flush=True)
    async with server:
        await server.serve_forever()


def main() -> None:
    parser = argparse.ArgumentParser(prog="aip-broker", description="Action Intent Protocol broker")
    parser.add_argument("--socket", help="Unix socket path (default: $XDG_RUNTIME_DIR/aip/broker.sock)")
    parser.add_argument("--tcp", help="Listen on HOST:PORT instead. Default on platforms without Unix sockets.")
    parser.add_argument("--token-file", help="Where to write the TCP token (default: next to the socket)")
    parser.add_argument("--policy", help="JSON file of rules that raise risk for matching actions")
    parser.add_argument("--rate", type=float, default=50.0, help="Messages per second per connection; 0 disables")
    parser.add_argument("--confirm-timeout-ms", type=int, default=20_000, help="How long a confirmation stays open")
    args = parser.parse_args()
    try:
        asyncio.run(_run(args))
    except KeyboardInterrupt:
        pass


if __name__ == "__main__":
    main()
