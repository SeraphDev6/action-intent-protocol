# aip

Reference implementation of the Action Intent Protocol (AIP), draft 01.

AIP lets a slow, uncertain input source (eye gaze, a switch, an EEG or EMG
decoder, an AI agent) choose among actions that applications declare. A
broker sits between sources and providers: it publishes what is possible now,
takes ranked guesses with confidence, and decides whether to act, ask, or wait.

This is a working draft. Every gate threshold is a placeholder that has not
been tested with users.

## What is here

| Package | What it is |
| --- | --- |
| `aip_broker` | The broker: sessions, candidate sets, the gate, confirmation, undo and redo |
| `aip_client` | Client library for writing sources and providers |
| `aip_scan` | A single-switch scanning source that runs in a terminal |
| `aip_mcp` | An adapter that offers any MCP server's tools as AIP actions |

Together they make one complete loop: one key or switch can drive the tools
of an MCP server, with confirmation before anything that changes state.

## Try the loop

```
pip install -e ".[dev,mcp]"
python -m pytest                              # 55 tests

python -m aip_broker                          # terminal 1
python -m aip_mcp examples/notes.json         # terminal 2
python -m aip_scan --dwell 1.2                # terminal 3: SPACE is the switch
```

The highlight moves down the list. Press SPACE on "Read notes" and it runs.
Press it on "Add note: call back" and the scanner asks first, with the
highlight starting on "No".

`python examples/demo.py` shows the broker's decisions without any sockets.

## Transports

- **Unix socket** (default on Linux and macOS): `$XDG_RUNTIME_DIR/aip/broker.sock`,
  mode 0600. On Linux the broker also checks that the connecting process runs
  as the same user.
- **Localhost TCP** (default on Windows, or `--tcp HOST:PORT`): every
  connection must send the token from the broker's token file in its hello.

Messages are newline-delimited JSON, one object per line.

## Broker options

```
python -m aip_broker --policy examples/policy.json --rate 50 --confirm-timeout-ms 20000
```

A policy file raises the risk of matching actions or gates them as
irreversible. It can never lower what a provider declared.

## Writing a provider

```python
from aip_client import ProviderClient, connect

provider = ProviderClient(await connect(), name="Lights", provider="org.example.lights")

@provider.action("light.toggle", title="Toggle lamp", effect="reversible", undo="light.toggle")
async def toggle(params):
    ...
    return [{"summary": "Lamp is on", "undo": {"action": "light.toggle", "params": {}}}]

await provider.start()
await provider.offer([{"action": "light.toggle"}])
await provider.run()
```

## Writing a source

```python
from aip_client import SourceClient, connect

source = SourceClient(await connect(), name="my-decoder", modality="eeg", max_choices=4)
await source.start()
await source.engage()
async for message in source.events():       # source.candidates is kept current
    ...
    await source.intent([("c1a2b3", 0.71), ("c9f8e7", 0.18)], none=0.08)
```

## Status

Verified here: the test suite, and the three real processes above talking
over a socket with the scanner driven through a pseudo-terminal.

Not verified: anything on macOS or Windows, and any use by a person with a
real switch. See `DECISIONS.md` for what was decided along the way and why.

## Not built yet

- A browser adapter, the provider most people would use first.
- A Talon plugin as a gaze source.
- Text entry: actions whose parameters need free text are reachable only
  through presets.
- Windows named pipes, and a binary encoding.

## License

Apache License 2.0. See `LICENSE`. Copyright 2026 Wesley Giles.
