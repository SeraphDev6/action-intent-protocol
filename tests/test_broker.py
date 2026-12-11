import asyncio
import json

from aip_broker import Broker, Thresholds
from harness import FakePeer, complete, intent, mail, run, source

ARCHIVED = [
    {"summary": "Message moved to Archive", "undo": {"action": "mail.unarchive", "params": {"message": "m-1"}}}
]


@run
async def test_handshake_and_first_snapshot():
    broker = Broker()
    await mail(broker)
    src = await source(broker)
    assert src.of("welcome")[0]["session"].startswith("s-")
    assert src.labels() == ["Archive message", "Send reply", "Next message", "Stop listening"]
    assert src.last("candidates.snapshot")["candidates"][0]["from"] == "Mail"


@run
async def test_set_never_exceeds_max_choices_and_pages_with_more():
    broker = Broker()
    offers = [{"action": "mail.archive", "params": {"message": f"m-{i}"}, "weight": 1 - i / 20} for i in range(10)]
    await mail(broker, offers)
    src = await source(broker, max_choices=5)
    first = src.last("candidates.snapshot")["candidates"]
    assert len(first) == 5
    assert [c["cid"] for c in first[-2:]] == ["$more", "$disengage"]

    await intent(broker, src, [("$more", 0.9)])
    second = src.last("candidates.snapshot")["candidates"]
    assert len(second) <= 5
    assert {c["cid"] for c in first[:3]}.isdisjoint({c["cid"] for c in second[:3]})


@run
async def test_confident_reversible_intent_acts_and_can_be_undone():
    broker = Broker()
    provider = await mail(broker)
    src = await source(broker)

    await intent(broker, src, [(src.cid("Archive"), 0.9), (src.cid("Next"), 0.05)])
    invoke = provider.last("action.invoke")
    assert invoke["action"] == "mail.archive" and invoke["params"] == {"message": "m-1"}
    assert not src.of("confirm.request")

    await complete(broker, provider, side_effects=ARCHIVED)
    status = src.last("action.status")
    assert status["state"] == "completed"
    assert status["side_effects"] == [{"summary": "Message moved to Archive"}]  # no undo params leak to sources
    assert "Undo: Message moved to Archive" in src.labels()

    await intent(broker, src, [("$undo", 0.9)])
    undo = provider.last("action.invoke")
    assert undo["action"] == "mail.unarchive" and undo["params"] == {"message": "m-1"}
    await complete(broker, provider)
    assert not any(label.startswith("Undo") for label in src.labels())


@run
async def test_provider_learns_nothing_about_the_source():
    broker = Broker()
    provider = await mail(broker)
    src = await source(broker, name="gaze-dwell", modality="gaze")
    await intent(broker, src, [(src.cid("Archive"), 0.9)])
    invoke = provider.last("action.invoke")
    assert set(invoke) == {"aip", "id", "session", "ts", "type", "invocation", "action", "params", "idempotency_key"}
    assert "gaze" not in json.dumps(provider.out)


@run
async def test_irreversible_action_always_asks_and_needs_a_confident_approve():
    broker = Broker()
    provider = await mail(broker)
    src = await source(broker)

    await intent(broker, src, [(src.cid("Send"), 1.0)])
    assert not provider.of("action.invoke")
    request = src.last("confirm.request")
    assert request["summary"] == "Mail: Send reply (to=sender)"
    assert request["effect"] == "irreversible"

    await broker.handle(src, {"type": "confirm.response", "invocation": request["invocation"], "answer": "approve", "p": 0.7})
    assert not provider.of("action.invoke")  # below the approve bar: not counted

    await broker.handle(src, {"type": "confirm.response", "invocation": request["invocation"], "answer": "approve", "p": 0.93})
    assert provider.last("action.invoke")["action"] == "mail.send"


@run
async def test_deny_counts_at_lower_confidence_and_cancels():
    broker = Broker()
    provider = await mail(broker)
    src = await source(broker)
    await intent(broker, src, [(src.cid("Send"), 1.0)])
    request = src.last("confirm.request")
    await broker.handle(src, {"type": "confirm.response", "invocation": request["invocation"], "answer": "deny", "p": 0.6})
    assert "approval_denied" in src.codes()
    assert not provider.of("action.invoke")


@run
async def test_modify_makes_a_new_invocation_that_is_asked_about_again():
    broker = Broker()
    provider = await mail(broker)
    src = await source(broker)
    await intent(broker, src, [(src.cid("Send"), 1.0)])
    first = src.last("confirm.request")
    await broker.handle(
        src,
        {"type": "confirm.response", "invocation": first["invocation"], "answer": "modify", "p": 0.95,
         "params": {"to": "everyone"}},
    )
    second = src.last("confirm.request")
    assert second["invocation"] != first["invocation"]
    assert second["summary"] == "Mail: Send reply (to=everyone)"
    assert not provider.of("action.invoke")
    await broker.handle(src, {"type": "confirm.response", "invocation": second["invocation"], "answer": "approve", "p": 1.0})
    assert provider.last("action.invoke")["params"] == {"to": "everyone"}


@run
async def test_silence_is_never_consent():
    broker = Broker(confirm_timeout_ms=30)
    provider = await mail(broker)
    src = await source(broker)
    await intent(broker, src, [(src.cid("Send"), 1.0)])
    request = src.last("confirm.request")
    await asyncio.sleep(0.1)
    assert "approval_timeout" in src.codes()
    await broker.handle(src, {"type": "confirm.response", "invocation": request["invocation"], "answer": "approve", "p": 1.0})
    assert "unknown_invocation" in src.codes()
    assert not provider.of("action.invoke")


@run
async def test_stale_intent_is_refused_and_answered_with_the_current_set():
    broker = Broker()
    provider = await mail(broker)
    src = await source(broker)
    snapshots = len(src.of("candidates.snapshot"))
    await intent(broker, src, [(src.cid("Archive"), 0.9)], rev=src.rev - 1)
    assert src.codes() == ["stale_candidates"]
    assert len(src.of("candidates.snapshot")) == snapshots + 1
    assert not provider.of("action.invoke")


@run
async def test_growing_evidence_cannot_trigger_the_same_action_twice():
    broker = Broker()
    provider = await mail(broker)
    src = await source(broker)
    rev, cid = src.rev, src.cid("Archive")
    await intent(broker, src, [(cid, 0.9)], rev=rev)
    await intent(broker, src, [(cid, 0.95)], rev=rev)
    assert len(provider.of("action.invoke")) == 1
    assert "stale_candidates" in src.codes()


@run
async def test_intents_are_dropped_until_the_source_engages():
    broker = Broker()
    provider = await mail(broker)
    src = await source(broker, engage=False)
    await broker.handle(src, {"type": "intent", "rev": 0, "ranked": [{"cid": "c1", "p": 1.0}]})
    assert src.codes() == ["not_engaged"]
    assert not provider.of("action.invoke")


@run
async def test_disengage_candidate_stops_listening():
    broker = Broker()
    provider = await mail(broker)
    src = await source(broker)
    await intent(broker, src, [("$disengage", 0.9)])
    await broker.handle(src, {"type": "intent", "rev": src.rev, "ranked": [{"cid": src.cid("Archive"), "p": 1.0}]})
    assert "not_engaged" in src.codes()
    assert not provider.of("action.invoke")


@run
async def test_when_nothing_is_most_likely_the_broker_waits():
    broker = Broker()
    provider = await mail(broker)
    src = await source(broker)
    await intent(broker, src, [(src.cid("Next"), 0.3)], none=0.6)
    assert not provider.of("action.invoke") and not src.of("confirm.request") and not src.of("problem")


@run
async def test_an_agent_cannot_confirm_its_own_intent():
    broker = Broker()
    provider = await mail(broker)
    human = await source(broker, name="switch", modality="switch")
    agent = await source(broker, name="assistant", kind="agent", modality=None)

    await intent(broker, agent, [(agent.cid("Send"), 0.99)])
    assert not agent.of("confirm.request")
    request = human.last("confirm.request")

    await broker.handle(agent, {"type": "confirm.response", "invocation": request["invocation"], "answer": "approve", "p": 1.0})
    assert "approval_denied" in agent.codes()
    assert not provider.of("action.invoke")

    await broker.handle(human, {"type": "confirm.response", "invocation": request["invocation"], "answer": "approve", "p": 1.0})
    assert provider.last("action.invoke")["action"] == "mail.send"


@run
async def test_an_agent_alone_cannot_get_an_irreversible_action_through():
    broker = Broker()
    provider = await mail(broker)
    agent = await source(broker, name="assistant", kind="agent")
    await intent(broker, agent, [(agent.cid("Send"), 0.99)])
    assert agent.codes() == ["no_confirmer"]
    assert not provider.of("action.invoke")


@run
async def test_agent_confidence_can_be_capped():
    broker = Broker(thresholds=Thresholds(agent_p_cap=0.7))
    provider = await mail(broker)
    human = await source(broker, name="switch")
    agent = await source(broker, name="assistant", kind="agent")
    await intent(broker, agent, [(agent.cid("Archive"), 0.99)])
    assert not provider.of("action.invoke")  # 0.99 capped to 0.7: asks instead of acting
    assert human.of("confirm.request")


@run
async def test_a_failed_undo_costs_the_provider_its_reversible_status():
    broker = Broker()
    provider = await mail(broker)
    src = await source(broker)
    await intent(broker, src, [(src.cid("Archive"), 0.9)])
    await complete(broker, provider, side_effects=ARCHIVED)
    await intent(broker, src, [("$undo", 0.9)])
    await complete(broker, provider, state="failed")

    await intent(broker, src, [(src.cid("Archive"), 0.95)])
    request = src.last("confirm.request")
    assert request["effect"] == "irreversible"
    assert len(provider.of("action.invoke")) == 2  # the archive and the failed undo, nothing new


@run
async def test_an_undo_awaiting_confirmation_is_not_offered_twice_and_returns_if_denied():
    broker = Broker()
    provider = await mail(broker)
    src = await source(broker)
    await intent(broker, src, [(src.cid("Archive"), 0.9)])
    await complete(broker, provider, side_effects=ARCHIVED)

    await intent(broker, src, [("$undo", 0.6)])  # sure enough to ask, not to act
    request = src.last("confirm.request")
    assert request["summary"] == "Undo: Message moved to Archive"
    assert not any(label.startswith("Undo") for label in src.labels())

    await broker.handle(src, {"type": "confirm.response", "invocation": request["invocation"], "answer": "deny", "p": 0.9})
    assert any(label.startswith("Undo") for label in src.labels())
    assert len(provider.of("action.invoke")) == 1


@run
async def test_undo_entries_expire():
    now = [0.0]
    broker = Broker(clock=lambda: now[0])
    provider = await mail(broker)
    src = await source(broker)
    await intent(broker, src, [(src.cid("Archive"), 0.9)])
    await complete(broker, provider, side_effects=ARCHIVED)
    assert any(label.startswith("Undo") for label in src.labels())
    now[0] = 3601.0
    await broker.handle(provider, {"type": "actions.offer", "offers": [{"action": "mail.next"}]})
    assert not any(label.startswith("Undo") for label in src.labels())


@run
async def test_bad_offers_and_unknown_actions_are_refused():
    broker = Broker()
    provider = await mail(broker)
    await broker.handle(provider, {"type": "actions.offer", "offers": [{"action": "mail.archive", "params": {}}]})
    await broker.handle(provider, {"type": "actions.offer", "offers": [{"action": "mail.delete"}]})
    assert provider.codes() == ["bad_params", "unknown_action"]


@run
async def test_reversible_action_must_name_its_undo():
    broker = Broker()
    provider = FakePeer()
    await broker.handle(provider, {"type": "hello", "role": "provider", "name": "Notes", "provider": "org.example.notes"})
    await broker.handle(
        provider, {"type": "actions.declare", "actions": [{"action": "note.pin", "title": "Pin", "effect": "reversible"}]}
    )
    assert provider.codes() == ["malformed_message"]


@run
async def test_version_and_role_rules():
    broker = Broker()
    peer = FakePeer()
    assert await broker.handle(peer, {"aip": "1.0", "type": "hello", "role": "source", "name": "x"}) is False
    assert peer.codes() == ["unsupported_version"]

    src = await source(broker)
    await broker.handle(src, {"type": "actions.offer", "offers": []})
    assert src.codes() == ["malformed_message"]

    stranger = FakePeer()
    await broker.handle(stranger, {"type": "engage", "on": True})
    assert stranger.codes() == ["malformed_message"]


@run
async def test_provider_disconnect_withdraws_its_candidates():
    broker = Broker()
    provider = await mail(broker)
    src = await source(broker)
    await broker.disconnect(provider)
    assert src.labels() == ["Stop listening"]


@run
async def test_unknown_fields_are_ignored():
    broker = Broker()
    await mail(broker)
    src = FakePeer()
    await broker.handle(src, {"type": "hello", "role": "source", "name": "x", "future_field": {"a": 1}})
    assert src.of("welcome")
