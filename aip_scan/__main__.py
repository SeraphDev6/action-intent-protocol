"""Terminal switch scanner: ``python -m aip_scan [--dwell 1.2]``.

SPACE or ENTER is the switch. Most assistive switches can be set to send one
of those keys. Press q to quit.
"""

import argparse
import asyncio
import sys
import time

from aip_client import AipError, SourceClient, connect

from . import Scanner

CLEAR = "\x1b[2J\x1b[H"
REVERSE, RESET, DIM = "\x1b[7m", "\x1b[0m", "\x1b[2m"
SWITCH_KEYS = {" ", "\r", "\n"}


def render(scanner: Scanner) -> None:
    lines = [f"{DIM}AIP switch scanner. SPACE selects, q quits.{RESET}", ""]
    for i, item in enumerate(scanner.items):
        text = f" {item.label:<34} {item.note}"
        lines.append(f"{REVERSE}>{text}{RESET}" if i == scanner.index else f" {text}")
    lines += ["", scanner.status]
    sys.stdout.write(CLEAR + "\r\n".join(lines) + "\r\n")
    sys.stdout.flush()


class Keys:
    """Single key presses without waiting for Enter. POSIX uses termios; Windows polls msvcrt (untested)."""

    def __init__(self) -> None:
        self.queue: asyncio.Queue[str] = asyncio.Queue()
        self._restore = None

    def __enter__(self) -> "Keys":
        if sys.platform == "win32":
            return self
        import termios
        import tty

        fd = sys.stdin.fileno()
        if sys.stdin.isatty():
            self._restore = (fd, termios.tcgetattr(fd))
            tty.setcbreak(fd)
        asyncio.get_running_loop().add_reader(fd, self._read)
        return self

    def _read(self) -> None:
        data = sys.stdin.read(1)
        self.queue.put_nowait(data if data else "q")  # end of input quits

    def poll_windows(self) -> None:
        import msvcrt  # type: ignore[import-not-found]

        while msvcrt.kbhit():
            self.queue.put_nowait(msvcrt.getwch())

    def __exit__(self, *exc: object) -> None:
        if sys.platform == "win32":
            return
        import termios

        asyncio.get_running_loop().remove_reader(sys.stdin.fileno())
        if self._restore:
            termios.tcsetattr(self._restore[0], termios.TCSADRAIN, self._restore[1])


async def run(args: argparse.Namespace) -> None:
    tcp = None
    if args.tcp:
        host, _, port = args.tcp.rpartition(":")
        tcp = (host or "127.0.0.1", int(port))
    conn = await connect(args.socket, tcp)
    client = SourceClient(
        conn, name="switch-scanner", modality="switch", max_choices=args.max_choices, reports_confidence=False
    )
    await client.start()
    moved = [time.monotonic()]

    def changed() -> None:
        render(scanner)

    scanner = Scanner(client, on_change=changed)

    async def listen() -> None:
        async for message in client.events():
            await scanner.handle(message)
            if message["type"] != "action.status":
                moved[0] = time.monotonic()  # a new list restarts the dwell on its first item

    listener = asyncio.create_task(listen())
    await client.engage(True)
    with Keys() as keys:
        while not listener.done():
            if sys.platform == "win32":
                keys.poll_windows()
            try:
                key = await asyncio.wait_for(keys.queue.get(), 0.05)
            except asyncio.TimeoutError:
                key = ""
            if key == "q":
                break
            if key in SWITCH_KEYS:
                await scanner.press()
                moved[0] = time.monotonic()
            elif time.monotonic() - moved[0] >= args.dwell:
                scanner.tick()
                moved[0] = time.monotonic()
    listener.cancel()
    await conn.close()


def main() -> None:
    parser = argparse.ArgumentParser(prog="aip-scan", description="Single-switch scanning source for AIP")
    parser.add_argument("--dwell", type=float, default=1.2, help="Seconds the highlight rests on each item")
    parser.add_argument("--max-choices", type=int, default=10, help="Most items shown at once")
    parser.add_argument("--socket", help="Broker socket path")
    parser.add_argument("--tcp", help="Broker HOST:PORT, for a broker started with --tcp")
    args = parser.parse_args()
    try:
        asyncio.run(run(args))
    except (KeyboardInterrupt, AipError) as exc:
        if isinstance(exc, AipError):
            sys.exit(f"aip-scan: {exc}")
    except (ConnectionError, FileNotFoundError):
        sys.exit("aip-scan: no broker is listening. Start one with: python -m aip_broker")


if __name__ == "__main__":
    main()
