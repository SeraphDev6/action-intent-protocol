# Decision log

Decisions made while building the AIP reference implementation without
stopping to ask. Each says what was decided, why, and how to undo it.
Newest work is at the bottom.

## Needs you

**D1. Nothing was pushed to GitHub.**
The GitHub CLI token in this workspace is invalid, and the repository tools
available can attach an existing repo but cannot create one. I did not put
this code into any existing SeraphDev6 repo, because each of those is a
separate project. The code has a local git history ready to push.
*To resolve:* create an empty private repo (suggested name `aip`) and say so.

**D2. No license file.**
Open source was discussed as the plan, but which license is your call and it
is hard to take back once published.
*To resolve:* name one. Apache-2.0 would match ACAT and includes a patent grant.

## Protocol changes forced by the code (now in spec draft 01)

**D3. Providers send `actions.offer`.**
Draft 00 had the broker bind parameters from context, but only the provider
knows its context. Each offer list replaces the provider's previous one.

**D4. Sources hear the outcome.**
The broker forwards `action.status` to the source that asked, with side-effect
summaries and without undo parameters. A user needs to know what happened.

**D5. A decision consumes the revision.**
After the broker acts or asks, it issues a new `rev`. Without this, a source
whose evidence keeps growing could fire the same action twice.

**D6. `$disengage` is no longer in every set.**
Draft 00 required it. With undo, redo, stop and paging all reserved, a
4-choice source (realistic for EEG) had one slot left for real candidates.
Now reserved items are shown inline only when at least 4 real slots remain;
otherwise they sit behind `$menu`. Stop is always at most two selections away.
`max_choices` minimum dropped from 4 to 3.
*To undo:* set `INLINE_MIN_ROOM = 0` in `broker.py`.

**D7. New problem codes:** `malformed_message`, `unknown_invocation`, `busy`,
`no_confirmer`, `unauthorized`.

## The not-done list

**D8. Deltas are opt-in per source** (`deltas: true` in hello).
A delta lists removals and insertions with their final index. The broker
falls back to a snapshot when surviving candidates would change order, or when
the delta would not be smaller. A source that falls out of step sends
`engage` again to get a full snapshot.

**D9. Rate limit: token bucket, 50 messages a second with a burst of 100, per
connection.** Messages over the limit are dropped with a `rate_limited`
problem and the connection stays open. Numbers are guesses; `--rate` changes them.

**D10. Unix socket peer check.**
On Linux the broker reads the peer's user id and refuses other users. The
macOS and BSD code path is written but has not been run. Where the user id
cannot be read, the connection is allowed and the socket's 0600 mode is the
only protection.

**D11. TCP requires a token.**
The broker refuses to start on TCP without one. The CLI writes a fresh token
to a 0600 file at each start, and clients read it from there.

**D12. Windows named pipes: not built.**
I cannot run Windows here, and untested transport security code is worse
than none. TCP with a token is the Windows path and is the CLI default there.

**D13. Binary encoding: not built.**
There is no measured need on a local socket with sub-kilobyte messages, and
JSON can be read while debugging. Revisit if a source ever streams intents
fast enough to matter.

**D14. Redo is a separate `$redo` candidate.**
Undoing an action offers to redo it. Any new state-changing action clears the
redo history. Redo is recorded only when the original action produced exactly
one undo entry, because redoing half of a multi-effect action is ambiguous.

**D15. Policy rules are globs on `provider_id/action` and can only raise
stakes.** See `examples/policy.json`.

**D16. An undo or redo awaiting confirmation is taken out of its log.**
It returns if the confirmation is denied or times out. This stops the same
entry being selected twice.

## Past the broker

**D17. The project is one repo, `aip`, with four packages.**
Broker, client library, scanner and MCP adapter share message definitions and
tests. Split later if any of them needs its own release cycle.

**D18. Built a client library before any adapter.**
Every source and provider needs the same connection, hello and delta
handling. Providers built on it never repeat work for the same idempotency key.

**D19. First source: a single-switch scanner in a terminal.**
A switch is the most reliable input, needs no hardware beyond a key, and can
be tested without a camera. In a confirmation the highlight starts on "No",
so a mistimed press cancels and never approves. Windows key reading is
written but untested.

**D20. First provider adapter: MCP, not the browser.**
An MCP server already publishes named tools with schemas, so the adapter is
small and fully testable here. A browser extension cannot be tested in this
workspace. The browser adapter is still the one most users need first.

**D21. MCP stakes mapping is conservative.**
`readOnlyHint: true` maps to safe. Everything else is irreversible, so the
broker always asks; risk 2 unless the tool says `destructiveHint: false`.
MCP has no undo, so no bridged tool is ever reversible. Tools that need
arguments are offered only through presets in the adapter's config.

**D22. The adapter targets MCP Python SDK 2.x.**
That is what installs today, and its API differs from 1.x (`MCPServer`
replaces `FastMCP`, a high-level `Client`). It will not run against 1.x.

**D23. Gate thresholds are unchanged.**
They are still invented. Nothing here is evidence for them.

## Deliberately not started

- **Browser adapter and Talon plugin:** neither can be run here.
- **Text entry:** an open design problem, listed in the spec's open issues.
- **Bringing the use case to the IETF agentproto group:** that is a message
  sent in your name, so it is yours to send.
