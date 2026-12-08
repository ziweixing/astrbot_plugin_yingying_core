"""Audience-filtered context, explicit relationships and atomic tool-history trim."""

import asyncio
import hashlib
import json

import pytest
from astrbot_plugin_yingying_core.context import Context, ContextRequest
from astrbot_plugin_yingying_core.contracts import Actor, InputEvent, ScopeKey
from astrbot_plugin_yingying_core.ingress import Ingress
from astrbot_plugin_yingying_core.memory.claims import (
    ClaimCandidate,
    Claims,
    ConsolidationBatch,
    Support,
)
from astrbot_plugin_yingying_core.memory.evidence import Evidence
from astrbot_plugin_yingying_core.memory.payloads import Payloads
from astrbot_plugin_yingying_core.persona import Persona
from astrbot_plugin_yingying_core.store import Repository, StoreError

SCOPE = str(ScopeKey("fixture", "bot", "group", "A"))
ACTOR = Actor(platform_instance="fixture", account_id="member", kind="member")


@pytest.fixture
def repo(tmp_path):
    store = Repository(tmp_path / "memory.db")
    store.migrate(now_ms=1)
    yield store
    store.close()


def request(**updates):
    fields = {
        "purpose": "chat",
        "scope": SCOPE,
        "actor": ACTOR,
        "topic": "",
        "input_cap": 4000,
        "persona_version": "confirmed-v1",
        "system_prompt": "Confirmed stable identity.",
        "state_revision": 0,
        "current_message": {"role": "user", "content": "current question"},
    }
    fields.update(updates)
    return ContextRequest(**fields)


def test_native_tool_pairs_and_reasoning_survive_trimming(repo):
    history = (
        {"role": "system", "content": "Confirmed stable identity."},
        {"role": "user", "content": "OLD HISTORY " * 400},
        {
            "role": "assistant",
            "content": None,
            "reasoning_content": "protocol-required field",
            "tool_calls": [
                {
                    "id": "call-1",
                    "type": "function",
                    "function": {"name": "fixture.read", "arguments": "{}"},
                }
            ],
        },
        {"role": "tool", "tool_call_id": "call-1", "content": "actual fixture result"},
    )
    packet = Context(repo, lambda: 1).build(request(history=history, input_cap=1200))
    serialized = json.dumps(packet.messages)
    assert "OLD HISTORY" not in serialized
    assert (
        "protocol-required field" in serialized
        and "actual fixture result" in serialized
    )
    assert sum(message["role"] == "system" for message in packet.messages) == 1
    assert packet.messages[-1]["content"] == "current question"
    assert packet.token_breakdown["total"] == packet.token_estimate <= 1200


@pytest.mark.parametrize(
    "history",
    [
        ({"role": "tool", "tool_call_id": "unknown", "content": "orphan"},),
        ({"role": "assistant", "tool_calls": [{"id": "x"}]},),
        ({"role": "system", "content": "unconfirmed replacement"},),
        ({"role": "assistant", "tool_calls": [{"id": "x"}, {"id": "x"}]},),
    ],
)
def test_malformed_protocol_never_reaches_model(repo, history):
    with pytest.raises(StoreError, match="INVALID_TOOL_HISTORY"):
        Context(repo, lambda: 1).build(request(history=history))


def test_tools_require_explicit_policy_and_fixed_prefix_is_never_truncated(repo):
    tools = (
        {"type": "function", "function": {"name": "fixture.read"}},
        {"type": "function", "function": {"name": "ungranted.write"}},
    )
    with pytest.raises(StoreError, match="CAPABILITY_UNAVAILABLE"):
        Context(repo, lambda: 1).build(request(tools=tools))
    packet = Context(repo, lambda: 1, tool_policy=lambda req: {"fixture.read"}).build(
        request(tools=tools)
    )
    assert [tool["function"]["name"] for tool in packet.tools] == ["fixture.read"]
    with pytest.raises(StoreError, match="BUDGET_DENIED"):
        Context(repo, lambda: 1).build(request(input_cap=10))
    with pytest.raises(StoreError, match="AMBIGUOUS_TOOL_NAME"):
        Context(repo, lambda: 1, tool_policy=lambda req: {"fixture.read"}).build(
            request(tools=(tools[0], tools[0]))
        )


def test_relationship_is_exact_binding_not_name_or_other_scope(repo):
    persona = Persona(
        repo, relationship_bindings={(SCOPE, ACTOR.key): "trusted relationship fixture"}
    )
    context = Context(repo, lambda: 1, persona=persona)
    assert "trusted relationship" in json.dumps(context.build(request()).messages)
    other = Actor(platform_instance="fixture", account_id="imposter", kind="member")
    assert "trusted relationship" not in json.dumps(
        context.build(request(actor=other)).messages
    )
    other_scope = str(ScopeKey("fixture", "other-bot", "group", "A"))
    assert "trusted relationship" not in json.dumps(
        context.build(request(scope=other_scope)).messages
    )


def test_scoped_cards_deduplicate_roots_and_disappear_after_delete(repo):
    payloads = Payloads(repo, lambda: 100)
    text = "我不吃辣"
    ref = payloads.stage(scope=SCOPE, text=text)
    event = InputEvent(
        command_id="input",
        scope=SCOPE,
        actor=ACTOR,
        kind="message",
        occurred_at=100,
        payload_ref=ref,
        digest=hashlib.sha256(text.encode()).hexdigest(),
        external_message_id="input",
    )
    source = asyncio.run(Ingress(repo, lambda: 100, payloads=payloads).accept(event))
    candidate = ClaimCandidate(
        subject_id=ACTOR.key,
        aspect="饮食",
        value="不吃辣",
        support=(Support(evidence_id=source.evidence_id, quote="不吃辣"),),
    )
    claim = asyncio.run(
        Claims(repo, lambda: 200, payloads.read).consolidate(
            ConsolidationBatch(
                command_id="claim",
                expected_revision=0,
                scope=SCOPE,
                evidence_ids=(source.evidence_id,),
                claims=(candidate,),
            )
        )
    )["claim_ids"][0]
    repo.connection.execute(
        "INSERT INTO yy_projections VALUES('card',1,1,1,'relationship',?,'scope',?,'SCOPED_CANARY 不吃辣','','',1,'active')",
        (SCOPE, ACTOR.key),
    )
    repo.connection.execute(
        "INSERT INTO yy_projection_dependencies VALUES('card','claim',?,1)", (claim,)
    )
    repo.connection.execute(
        "INSERT INTO yy_projections VALUES('legacy',1,1,1,'self','internal/yingying','internal','yingying','GLOBAL_PRIVATE_CANARY','','',1,'active')"
    )
    repo.connection.execute(
        "INSERT INTO yy_projections VALUES('role',1,1,1,'role',?,'scope','yingying','UNVERIFIED_ROLE_CANARY','','',1,'active')",
        (SCOPE,),
    )
    context = Context(repo, lambda: 200)
    packet = context.build(request(topic="饮食"), prefer_memory=False)
    rendered = json.dumps(packet.messages, ensure_ascii=False)
    assert rendered.count("不吃辣") == 1 and "SCOPED_CANARY" in rendered
    assert (
        "GLOBAL_PRIVATE_CANARY" not in rendered
        and "UNVERIFIED_ROLE_CANARY" not in rendered
    )
    other_scope = str(ScopeKey("fixture", "bot", "group", "B"))
    assert "SCOPED_CANARY" not in json.dumps(
        context.build(request(scope=other_scope, topic="饮食")).messages
    )
    asyncio.run(
        Evidence(repo, lambda: 300).tombstone(
            command_id="delete",
            scope=SCOPE,
            evidence_id=source.evidence_id,
            expected_revision=1,
        )
    )
    assert "SCOPED_CANARY" not in json.dumps(
        context.build(request(topic="饮食")).messages
    )
