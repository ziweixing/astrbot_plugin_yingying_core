"""Offline tests for W5: Dual-model fast path & fallback, semantic emoji pool, and proactive circuit breaker."""

from __future__ import annotations

import asyncio
import hashlib
import json
import time
from dataclasses import replace
from pathlib import Path
from types import SimpleNamespace
from uuid import uuid4

import pytest
from pydantic import ValidationError

from astrbot_plugin_yingying_core.activity_view import read_activity
from astrbot_plugin_yingying_core.adapters import plugin_http
from astrbot_plugin_yingying_core.contracts import Actor, EvidenceRef, InputEvent
from astrbot_plugin_yingying_core.conversation_actions import can_use_expression_fast_path
from astrbot_plugin_yingying_core.delivery import (
    PROACTIVE_BREAKER_BASE_MS,
    PROACTIVE_BREAKER_MAX_MS,
    Receipt,
    SpeechRequest,
    classify_proactive_rejection,
)
from astrbot_plugin_yingying_core.group_observation import (
    w5_optimization_metadata,
)
from astrbot_plugin_yingying_core.m4 import ParticipationIntent
from astrbot_plugin_yingying_core.person import PersonService
from astrbot_plugin_yingying_core.qq_expression import (
    select_curated_emoji,
    select_semantic_emoji,
)
from astrbot_plugin_yingying_core.store import Repository, StoreError
from test_m2_plugin_memory import profile as make_m2_profile
from test_m3x_qq_native import FAKE_CLIENT, construct, receive
from test_plugin_mvp0 import fake_http
from test_settings_view import setup_view

GROUP_SCOPE = "official/app-123/group/group-456"
EVENT_MODULE = "astrbot.core.platform.sources.qqofficial.qqofficial_message_event"


def _qq_group_event(
    message_id: str,
    sends: list,
    *,
    text: str,
    sender_id: str = "user-openid",
    directed: bool = False,
    group: str = "group-456",
):
    Plain = type("Plain", (), {"text": text})
    At = type("At", (), {"qq": "qq_official"})

    async def send(self, message):
        sends.append((message_id, message))
        return True

    return type(
        "QQOfficialMessageEvent",
        (),
        {
            "__module__": EVENT_MODULE,
            "get_platform_id": lambda s: "official",
            "get_message_type": lambda s: SimpleNamespace(name="GROUP_MESSAGE"),
            "get_group_id": lambda s: group,
            "get_sender_id": lambda s: sender_id,
            "get_self_id": lambda s: "qq_official",
            "get_messages": lambda s: [Plain(), At()] if directed else [Plain()],
            "get_message_str": lambda s: text,
            "is_at_or_wake_command": directed,
            "message_obj": SimpleNamespace(message_id=message_id),
            "bot": FAKE_CLIENT,
            "send": send,
            "stop_event": lambda s: None,
            "is_stopped": lambda s: False,
            "set_extra": lambda s, key, value: None,
        },
    )()


async def _start_qq_runtime(
    tmp_path: Path,
    monkeypatch,
    *,
    profile_updates: dict | None = None,
    clock_fn=None,
):
    tmp_path.mkdir(parents=True, exist_ok=True)
    runtime, binding, deletions, _, _ = construct(
        tmp_path,
        monkeypatch,
        groups=("group-456",),
        m4_groups=("group-456",),
        m5_enabled=True,
        unlimited=True,
    )
    if profile_updates:
        runtime.release_profile = runtime.release_profile.model_copy(
            update=profile_updates
        )
        runtime.delivery.set_proactive_breaker_enabled(
            bool(
                runtime.release_profile.version == "mvp0-plugin-qq-v1"
                and runtime.release_profile.m4_enabled
                and runtime.release_profile.proactive_circuit_breaker_enabled
            )
        )
    if clock_fn is not None:
        for obj in (
            runtime,
            runtime.scheduler,
            runtime.payloads,
            runtime.ingress,
            runtime.evidence,
            runtime.context,
            runtime.mind,
            runtime.knowledge,
            runtime.policy,
            runtime.tasks,
            runtime.execution,
            runtime.commitments,
            runtime.consolidation,
            runtime.rolling_summary,
            runtime.gateway,
            runtime.delivery,
            runtime.delivery.attention,
            runtime.reminders,
            runtime.social,
            runtime.notifications,
            runtime.event_registry,
        ):
            if obj is not None and hasattr(obj, "clock"):
                obj.clock = clock_fn
    if runtime.transport is not None and getattr(runtime.transport, "binding", None):
        ctx = runtime.transport.binding.context
        if getattr(ctx, "send_message", None) is None:
            async def _noop_send_message(*_args, **_kwargs):
                return True

            ctx.send_message = _noop_send_message
    service = PersonService(
        runtime.repository, runtime.clock, administrator_capability=object()
    )
    await runtime.start(deletion_manifest=deletions, legacy_writers_stopped=True)
    runtime.install_m3x_scope(
        scope=GROUP_SCOPE,
        platform_type="qq_official",
        platform_instance="official",
        application_id="app-123",
        binding_revision=1,
        persons=service,
        native=True,
    )
    return runtime, binding


def test_w5_migration_060_profile_validation_and_settings_roundtrip(tmp_path):
    migrations_dir = Path(__file__).resolve().parent.parent / "migrations"
    all_sql = sorted(migrations_dir.glob("*.sql"))
    assert len(all_sql) >= 60
    assert all_sql[59].name == "060_w5_scheduling_and_breakers.sql"

    pre_060 = tmp_path / "pre_060"
    pre_060.mkdir()
    for sql_file in all_sql[:59]:
        (pre_060 / sql_file.name).write_text(
            sql_file.read_text(encoding="utf-8"), encoding="utf-8"
        )
    repo = Repository(tmp_path / "upgrade60.db")
    try:
        repo.migrate(now_ms=1000, directory=pre_060)
        tables_before = {
            r[0]
            for r in repo.connection.execute(
                "SELECT name FROM sqlite_master WHERE type='table'"
            ).fetchall()
        }
        assert "yy_group_view_state" not in tables_before
        assert "yy_proactive_circuit_breakers" not in tables_before

        repo.migrate(now_ms=2000)
        repo.migrate(now_ms=3000)
        tables_after = {
            r[0]
            for r in repo.connection.execute(
                "SELECT name FROM sqlite_master WHERE type='table'"
            ).fetchall()
        }
        assert {
            "yy_group_view_state",
            "yy_proactive_circuit_breakers",
        }.issubset(tables_after)
        assert repo.connection.execute("PRAGMA integrity_check").fetchone()[0] == "ok"
        assert not repo.connection.execute("PRAGMA foreign_key_check").fetchall()
    finally:
        repo.close()

    with pytest.raises(ValidationError, match="W5_OPTIMIZATION_QQ_ONLY"):
        make_m2_profile(
            tmp_path,
            version="mvp0-plugin-m3-v1",
            expression_fast_path_enabled=True,
        )
    with pytest.raises(ValidationError, match="PROACTIVE_BREAKER_REQUIRES_M4"):
        make_m2_profile(
            tmp_path,
            version="mvp0-plugin-qq-v1",
            m4_enabled=False,
            proactive_circuit_breaker_enabled=True,
        )
    with pytest.raises(ValidationError, match="QQ_SEMANTIC_EMOJI_REQUIRES_EMOJI"):
        make_m2_profile(
            tmp_path,
            version="mvp0-plugin-qq-v1",
            qq_emoji_enabled=False,
            qq_semantic_emoji_enabled=True,
        )

    prof = make_m2_profile(
        tmp_path,
        version="mvp0-plugin-qq-v1",
        owned_scope=GROUP_SCOPE,
        isolation="existing_instance",
        qq_group_allowlist=("group-456",),
        m4_enabled=True,
        m4_groups=("group-456",),
        qq_emoji_enabled=True,
        qq_emoji_allowed_scopes=(GROUP_SCOPE,),
    )
    assert not hasattr(prof, "group_view_sampling_enabled")
    assert not hasattr(prof, "group_view_frequency_pct")
    assert prof.expression_fallback_to_main_enabled is False
    assert prof.expression_fast_path_enabled is False
    assert prof.qq_semantic_emoji_enabled is False
    assert prof.proactive_circuit_breaker_enabled is False

    meta = w5_optimization_metadata()
    assert set(meta) == {
        "expression_fallback_to_main_enabled",
        "expression_fast_path_enabled",
        "qq_semantic_emoji_enabled",
        "proactive_circuit_breaker_enabled",
    }

    profile_path = tmp_path / "settings_profile.json"
    profile_path.write_text(
        json.dumps(prof.model_dump(mode="json"), ensure_ascii=False),
        encoding="utf-8",
    )
    _, load, save = setup_view(profile_path, enabled=True)
    initial = load()
    assert "w5_optimization_schema" in initial
    assert initial["w5_optimization_status"]["saved"] == {
        "expression_fallback_to_main_enabled": False,
        "expression_fast_path_enabled": False,
        "qq_semantic_emoji_enabled": False,
        "proactive_circuit_breaker_enabled": False,
    }

    saved = save(
        {
            "revision": initial["revision"],
            "expression_fallback_to_main_enabled": True,
            "expression_fast_path_enabled": True,
            "qq_semantic_emoji_enabled": True,
            "proactive_circuit_breaker_enabled": True,
        }
    )
    assert saved["status"] == "success"
    w5_saved = saved["data"]["w5_optimization_status"]["saved"]
    assert w5_saved == {
        "expression_fallback_to_main_enabled": True,
        "expression_fast_path_enabled": True,
        "qq_semantic_emoji_enabled": True,
        "proactive_circuit_breaker_enabled": True,
    }

    # Turning off m4_enabled / qq_emoji_enabled cascades dependent W5 toggles off cleanly
    rolled = save(
        {
            "revision": saved["data"]["revision"],
            "m4_enabled": False,
            "qq_emoji_enabled": False,
        }
    )
    assert rolled["status"] == "success"
    after_rollback = rolled["data"]["w5_optimization_status"]["saved"]
    assert after_rollback["proactive_circuit_breaker_enabled"] is False
    assert after_rollback["qq_semantic_emoji_enabled"] is False


def test_w5_legacy_sampling_profile_fields_ignored_and_direct_unblocked(tmp_path, monkeypatch):
    # Pre-07 profile.json containing legacy group_view_sampling_* loads cleanly without failing StrictContract
    prof = make_m2_profile(
        tmp_path,
        version="mvp0-plugin-qq-v1",
        owned_scope=GROUP_SCOPE,
        isolation="existing_instance",
        qq_group_allowlist=("group-456",),
        m4_enabled=True,
        m4_groups=("group-456",),
    )
    legacy_payload = {
        **prof.model_dump(mode="json"),
        "group_view_sampling_enabled": True,
        "group_view_frequency_pct": 0,
    }
    profile_path = tmp_path / "legacy_compat.json"
    profile_path.write_text(json.dumps(legacy_payload, ensure_ascii=False), encoding="utf-8")
    _, load, save = setup_view(profile_path, enabled=True)
    snap = load()
    assert set(snap["w5_optimization_status"]["saved"]) == {
        "expression_fallback_to_main_enabled",
        "expression_fast_path_enabled",
        "qq_semantic_emoji_enabled",
        "proactive_circuit_breaker_enabled",
    }
    saved = save({"revision": snap["revision"], "expression_fast_path_enabled": True})
    assert saved["status"] == "success"
    disk = json.loads(profile_path.read_text(encoding="utf-8"))
    assert "group_view_sampling_enabled" not in disk
    assert "group_view_frequency_pct" not in disk

    async def run():
        clock_box = [int(time.time() * 1000)]
        calls = fake_http(
            monkeypatch,
            response_content="我在呀！",
        )
        rt, binding = await _start_qq_runtime(
            tmp_path / "rt_sample",
            monkeypatch,
            clock_fn=lambda: clock_box[0],
        )
        try:
            sends: list = []
            dir_evt = _qq_group_event(
                "msg-dir-1", sends, text="盈盈在吗", directed=True
            )
            await receive(rt, binding, dir_evt)
            clock_box[0] += 50
            while await rt.run_next():
                pass
            assert len(calls) >= 1
        finally:
            await rt.close()

    asyncio.run(run())


def _patch_split_http(runtime, monkeypatch, responder):
    adapter = runtime.gateway.adapter
    adapter.expression_binding = replace(
        adapter.binding,
        provider_id="expr-provider",
        model="expr-model",
        endpoint="https://expression.example/v1/chat/completions",
        api_key="expression-fixture-key",
    )
    bindings = {
        binding.endpoint: binding
        for binding in (adapter.binding, adapter.expression_binding)
    }

    class Response:
        def __init__(self, status: int, body: dict):
            self.status = status
            self._body = body
            self.content = self

        async def __aenter__(self):
            return self

        async def __aexit__(self, *_):
            return False

        async def read(self, _limit):
            return json.dumps(self._body, ensure_ascii=False).encode()

    class Client:
        def __init__(self, *, trust_env, **_):
            assert trust_env is False

        async def __aenter__(self):
            return self

        async def __aexit__(self, *_):
            return False

        def post(self, endpoint, *, json, headers, allow_redirects):
            assert allow_redirects is False
            b = bindings[endpoint]
            status, body = responder(b.model, json)
            return Response(status, body)

    monkeypatch.setattr(plugin_http.aiohttp, "ClientSession", Client)


def test_w5_dual_model_fast_path_and_safe_fallback_to_main(tmp_path, monkeypatch):
    # 1. Helper unit checks for fast path vs complex / meta-description rejection
    casual = ParticipationIntent(
        speak=True, intent="早呀！", motivation="打招呼", emotion="开心"
    )
    assert (
        can_use_expression_fast_path(casual, purpose="direct", user_text="早安")
        is True
    )

    meta_intent = ParticipationIntent(
        speak=True,
        intent="打招呼并温柔回应对方的问题",
        motivation="礼貌",
        emotion="温和",
    )
    assert (
        can_use_expression_fast_path(meta_intent, purpose="direct", user_text="早安")
        is False
    )
    assert (
        can_use_expression_fast_path(
            casual, purpose="direct", user_text="早安", has_tools_used=True
        )
        is False
    )
    assert (
        can_use_expression_fast_path(
            casual, purpose="direct", user_text="为什么天空是蓝色的？"
        )
        is False
    )

    # 2. End-to-end runtime: fast path skips expression HTTP call
    async def run_fast_path():
        rt, binding = await _start_qq_runtime(
            tmp_path / "rt_fp",
            monkeypatch,
            profile_updates={"expression_fast_path_enabled": True},
        )
        calls_fp: list[str] = []

        def responder(model_id, _payload):
            calls_fp.append(model_id)
            return (
                200,
                {
                    "model": model_id,
                    "usage": {"total_tokens": 25},
                    "choices": [
                        {
                            "message": {
                                "role": "assistant",
                                "content": json.dumps(
                                    {
                                        "speak": True,
                                        "intent": "早安呀～",
                                        "motivation": "早起问候",
                                        "emotion": "开心",
                                        "desire": None,
                                        "share_action": None,
                                        "share_next_at": None,
                                        "wait": None,
                                    },
                                    ensure_ascii=False,
                                ),
                            }
                        }
                    ],
                },
            )

        _patch_split_http(rt, monkeypatch, responder)
        try:
            sends: list = []
            evt = _qq_group_event("msg-fp-1", sends, text="早呀", directed=True)
            await receive(rt, binding, evt)
            await rt.run_next()
            assert calls_fp == ["deepseek-flash"]
            seg = rt.repository.connection.execute(
                "SELECT g.text FROM yy_speech_segments g JOIN yy_speeches s ON s.id=g.speech_id ORDER BY s.created_at DESC LIMIT 1"
            ).fetchone()
            assert seg["text"] == "早安呀～"
            audit = rt.repository.connection.execute(
                "SELECT reason_code FROM yy_audit WHERE reason_code='EXPRESSION_FAST_PATH'"
            ).fetchall()
            assert len(audit) == 1
            act = read_activity(rt)["w5_optimization"]
            assert act["expression_routing_counts"]["fast_path"] == 1
        finally:
            await rt.close()

    asyncio.run(run_fast_path())

    # 3. End-to-end runtime: expression model failure falls back safely to main model
    async def run_fallback():
        rt, binding = await _start_qq_runtime(
            tmp_path / "rt_fb",
            monkeypatch,
            profile_updates={
                "expression_fallback_to_main_enabled": True,
                "expression_fast_path_enabled": True,
            },
        )
        calls_fb: list[str] = []

        def responder(model_id, payload):
            calls_fb.append(model_id)
            msgs = payload.get("messages", [])
            last = msgs[-1]["content"] if msgs else ""
            if model_id == "expr-model":
                return 504, {"error": {"message": "expression timeout"}}
            if "意图" in last:
                return (
                    200,
                    {
                        "model": model_id,
                        "usage": {"total_tokens": 30},
                        "choices": [
                            {
                                "message": {
                                    "role": "assistant",
                                    "content": "（主模型兜底）其实瑞利散射让蓝光更容易散开啦。",
                                }
                            }
                        ],
                    },
                )
            return (
                200,
                {
                    "model": model_id,
                    "usage": {"total_tokens": 25},
                    "choices": [
                        {
                            "message": {
                                "role": "assistant",
                                "content": json.dumps(
                                    {
                                        "speak": True,
                                        "intent": "解释瑞利散射为什么让天空呈蓝色",
                                        "motivation": "回答问题",
                                        "emotion": "认真",
                                        "desire": None,
                                        "share_action": None,
                                        "share_next_at": None,
                                        "wait": None,
                                    },
                                    ensure_ascii=False,
                                ),
                            }
                        }
                    ],
                },
            )

        _patch_split_http(rt, monkeypatch, responder)
        try:
            sends: list = []
            evt = _qq_group_event(
                "msg-fb-1", sends, text="为什么天空是蓝色的？", directed=True
            )
            await receive(rt, binding, evt)
            await rt.run_next()
            assert calls_fb == ["deepseek-flash", "expr-model", "deepseek-flash"]
            seg = rt.repository.connection.execute(
                "SELECT g.text FROM yy_speech_segments g JOIN yy_speeches s ON s.id=g.speech_id ORDER BY s.created_at DESC LIMIT 1"
            ).fetchone()
            assert "主模型兜底" in seg["text"]
            act = read_activity(rt)["w5_optimization"]
            assert act["expression_routing_counts"]["fallback_to_main"] == 1
        finally:
            await rt.close()

    asyncio.run(run_fallback())


def test_w5_semantic_emoji_pool_and_scope_cooldown():
    # Legacy select_curated_emoji stays backward-compatible
    assert select_curated_emoji("哈哈今天好开心呀")["id"] == "smile"
    assert select_curated_emoji("谢谢你的帮忙") is None

    # Semantic emoji matches decision_emotion + decision_intent beyond top-3
    picked_thanks = select_semantic_emoji(
        "真的多亏你啦",
        "帮你修好啦",
        decision_emotion="感谢、欣喜",
        decision_intent="表达感谢并开心收下",
    )
    assert picked_thanks is not None and picked_thanks["id"] == "shy_thanks"

    # Cooldown skips recently used emoji ID and selects alternative or None
    picked_next = select_semantic_emoji(
        "真的很感动，有点好奇你怎么发现的",
        decision_emotion="好奇、感谢",
        decision_intent="好奇提问",
        recent_emoji_ids=("shy_thanks",),
    )
    assert picked_next is not None and picked_next["id"] == "thinking"

    # Exhausting all matching IDs in recent_emoji_ids yields None instead of repeating
    assert (
        select_semantic_emoji(
            "开心哈哈",
            decision_emotion="开心",
            decision_intent="愉快回应",
            recent_emoji_ids=("smile",),
        )
        is None
    )

    # Optional vector scoring selects closest semantic vector
    vec_catalog = [
        {
            "id": "vec_calm",
            "label": "平静",
            "asset_name": "builtin://vec_calm.png",
            "alt": "[平静]",
            "emotions": ("平静",),
            "intents": (),
            "cues": (),
            "vector": [1.0, 0.0],
        },
        {
            "id": "vec_hype",
            "label": "兴奋",
            "asset_name": "builtin://vec_hype.png",
            "alt": "[兴奋]",
            "emotions": ("兴奋",),
            "intents": (),
            "cues": (),
            "vector": [0.0, 1.0],
        },
    ]
    vec_picked = select_semantic_emoji(
        "走起！",
        catalog=vec_catalog,
        query_vector=[0.05, 0.99],
    )
    assert vec_picked is not None and vec_picked["id"] == "vec_hype"
    assert "semantic_score" in vec_picked


def test_w5_runtime_semantic_emoji_cooldown_integration(tmp_path, monkeypatch):
    async def run():
        rt, binding = await _start_qq_runtime(
            tmp_path / "rt_emoji",
            monkeypatch,
            profile_updates={
                "qq_emoji_enabled": True,
                "qq_emoji_allowed_scopes": (GROUP_SCOPE,),
                "qq_semantic_emoji_enabled": True,
            },
        )
        try:
            sends: list = []
            evt = _qq_group_event("msg-em-1", sends, text="太开心啦哈哈", directed=True)
            await receive(rt, binding, evt)
            source = rt.repository.connection.execute(
                "SELECT * FROM yy_evidence WHERE scope=? AND kind='message' ORDER BY ingest_seq DESC LIMIT 1",
                (GROUP_SCOPE,),
            ).fetchone()
            job = {"id": "job-em-1", "scope": GROUP_SCOPE}

            first_plan = rt._plan_speech_expression(
                job=job,
                source=source,
                purpose="direct",
                user_text="太开心啦哈哈",
                spoken_text="哈哈真开心！",
                raw_result_chars=12,
                work_send={},
                has_social_candidate=False,
                decision_emotion="开心",
                decision_intent="愉快回应",
            )
            assert first_plan["media_kind"] == "emoji"
            assert first_plan["media_ref"] == "smile"

            # Persist first_plan via real rt.delivery.enqueue + rt._save_speech_expression
            sp = rt.delivery.enqueue(
                SpeechRequest(
                    command_id="sp-em-" + uuid4().hex[:8],
                    scope=GROUP_SCOPE,
                    cause_id="cause-em-1",
                    purpose="direct",
                    text=first_plan["content"],
                    expected_conversation_revision=0,
                    expires_at=rt.clock() + 60_000,
                    evidence_refs=(EvidenceRef(id=source["id"], revision=source["revision"]),),
                )
            )
            rt._save_speech_expression(sp["id"], GROUP_SCOPE, first_plan)

            # Second plan in same scope has smile on cooldown and falls back cleanly or picks another emoji
            assert "smile" in rt._recent_scope_emoji_ids(GROUP_SCOPE)
            second_plan = rt._plan_speech_expression(
                job=job,
                source=source,
                purpose="direct",
                user_text="真的好奇妙呀",
                spoken_text="哇哈哈好开心，真好奇是怎么做的",
                raw_result_chars=18,
                work_send={},
                has_social_candidate=False,
                decision_emotion="开心、好奇",
                decision_intent="好奇提问",
            )
            assert second_plan["media_kind"] == "emoji"
            assert second_plan["media_ref"] == "thinking"
        finally:
            await rt.close()

    asyncio.run(run())


def _advance_clock(rt, clock_box: list[int], delta_ms: int) -> None:
    _ = rt
    clock_box[0] += delta_ms


def test_w5_proactive_circuit_breaker_backoff_reset_and_activity_alert(
    tmp_path, monkeypatch
):
    assert classify_proactive_rejection(StoreError("PERMISSION_DENIED")) == "PERMISSION_DENIED"
    assert classify_proactive_rejection("HTTP 429 rate_limit exceeded") == "RATE_LIMITED"

    async def run():
        clock_box = [int(time.time() * 1000)]
        rt, _ = await _start_qq_runtime(
            tmp_path / "rt_cb",
            monkeypatch,
            profile_updates={"proactive_circuit_breaker_enabled": True},
            clock_fn=lambda: clock_box[0],
        )
        try:
            assert rt.delivery.proactive_breaker_enabled is True
            # Before threshold (1, 2): not suspended
            r1 = rt.delivery.record_proactive_outcome(
                GROUP_SCOPE, succeeded=False, reason="PERMISSION_DENIED"
            )
            assert r1["tripped"] is False and r1["consecutive_rejections"] == 1
            assert rt.delivery.attention.reason(GROUP_SCOPE, "proactive") is None

            _advance_clock(rt, clock_box, 1000)
            r2 = rt.delivery.record_proactive_outcome(
                GROUP_SCOPE, succeeded=False, reason="RATE_LIMITED"
            )
            assert r2["tripped"] is False and r2["consecutive_rejections"] == 2
            assert rt.delivery.attention.reason(GROUP_SCOPE, "proactive") is None

            # 3rd consecutive rejection trips 1st backoff (5 minutes)
            _advance_clock(rt, clock_box, 1000)
            r3 = rt.delivery.record_proactive_outcome(
                GROUP_SCOPE, succeeded=False, reason="PERMISSION_DENIED"
            )
            assert r3["tripped"] is True and r3["trip_count"] == 1
            assert r3["suspended_until"] == clock_box[0] + PROACTIVE_BREAKER_BASE_MS
            assert (
                rt.delivery.attention.reason(GROUP_SCOPE, "proactive")
                == "PROACTIVE_CIRCUIT_OPEN"
            )
            # Direct replies are NEVER blocked by the proactive breaker
            assert rt.delivery.attention.reason(GROUP_SCOPE, "direct") is None

            # read_activity surfaces red alert & stays strictly read-only
            ver_before = rt.repository.connection.execute(
                "PRAGMA data_version"
            ).fetchone()[0]
            act = read_activity(rt)
            ver_after = rt.repository.connection.execute(
                "PRAGMA data_version"
            ).fetchone()[0]
            assert ver_before == ver_after
            w5_act = act["w5_optimization"]
            assert w5_act["proactive_circuit_breaker_enabled"] is True
            assert w5_act["open_circuit_breaker_count"] == 1
            assert len(w5_act["proactive_circuit_breakers"]) == 1
            cb = w5_act["proactive_circuit_breakers"][0]
            assert cb["scope"] == GROUP_SCOPE
            assert cb["is_open"] is True
            assert cb["alert_level"] == "red"
            assert cb["last_reason"] == "PERMISSION_DENIED"

            # 4th consecutive rejection escalates exponentially (2x = 10 minutes), capped at 24h
            _advance_clock(rt, clock_box, PROACTIVE_BREAKER_BASE_MS + 1000)
            assert rt.delivery.attention.reason(GROUP_SCOPE, "proactive") is None
            r4 = rt.delivery.record_proactive_outcome(
                GROUP_SCOPE, succeeded=False, reason="403 Forbidden"
            )
            assert r4["tripped"] is True and r4["trip_count"] == 2
            assert (
                r4["suspended_until"] == clock_box[0] + 2 * PROACTIVE_BREAKER_BASE_MS
            )

            # Cap at 24h
            for _ in range(12):
                clock_box[0] += 1000
                rcap = rt.delivery.record_proactive_outcome(
                    GROUP_SCOPE, succeeded=False, reason="PERMISSION_DENIED"
                )
            assert rcap["suspended_until"] == clock_box[0] + PROACTIVE_BREAKER_MAX_MS

            # Success resets rejections & trip count
            rt.delivery.record_proactive_outcome(GROUP_SCOPE, succeeded=True)
            reset_cb = rt.delivery.get_proactive_breaker(GROUP_SCOPE)
            assert reset_cb["consecutive_rejections"] == 0
            assert reset_cb["trip_count"] == 0
            assert reset_cb["suspended_until"] == 0

            # End-to-end Delivery.record_receipt(not_applied / submitted) integration
            msg_body = "hi proactive"
            payload_ref = rt.payloads.stage(scope=GROUP_SCOPE, text=msg_body)
            ev_res = await rt.ingress.accept(
                InputEvent(
                    command_id="ing-cb-" + uuid4().hex[:8],
                    scope=GROUP_SCOPE,
                    actor=Actor(
                        platform_instance="official",
                        account_id="u",
                        kind="member",
                    ),
                    kind="message",
                    occurred_at=clock_box[0],
                    payload_ref=payload_ref,
                    digest=hashlib.sha256(msg_body.encode()).hexdigest(),
                    external_message_id="evt-cb-" + uuid4().hex[:8],
                )
            )
            conv_rev = rt.repository.connection.execute(
                "SELECT revision FROM yy_conversations WHERE scope=?", (GROUP_SCOPE,)
            ).fetchone()[0]
            rt.delivery.enqueue(
                SpeechRequest(
                    command_id="sp-cmd-1",
                    scope=GROUP_SCOPE,
                    cause_id="cause-1",
                    purpose="proactive",
                    text="主动打声招呼",
                    expected_conversation_revision=conv_rev,
                    expires_at=clock_box[0] + 600_000,
                    evidence_refs=(EvidenceRef(id=ev_res.evidence_id, revision=1),),
                )
            )
            claim = rt.delivery.claim("w1")
            assert claim is not None
            await rt.delivery.record_receipt(
                Receipt(
                    command_id="rcpt-rej-1",
                    attempt_id=claim["attempt_id"],
                    scope=GROUP_SCOPE,
                    kind="not_applied",
                    occurred_at=clock_box[0],
                )
            )
            cb_after_rej = rt.delivery.get_proactive_breaker(GROUP_SCOPE)
            assert cb_after_rej["consecutive_rejections"] == 1

            # Subsequent submitted proactive receipt resets the breaker
            rt.delivery.enqueue(
                SpeechRequest(
                    command_id="sp-cmd-2",
                    scope=GROUP_SCOPE,
                    cause_id="cause-2",
                    purpose="proactive",
                    text="再次问候",
                    expected_conversation_revision=conv_rev,
                    expires_at=clock_box[0] + 600_000,
                    evidence_refs=(EvidenceRef(id=ev_res.evidence_id, revision=1),),
                )
            )
            claim2 = rt.delivery.claim("w1")
            assert claim2 is not None
            await rt.delivery.record_receipt(
                Receipt(
                    command_id="rcpt-ok-1",
                    attempt_id=claim2["attempt_id"],
                    scope=GROUP_SCOPE,
                    kind="submitted",
                    occurred_at=clock_box[0],
                )
            )
            cb_after_ok = rt.delivery.get_proactive_breaker(GROUP_SCOPE)
            assert cb_after_ok["consecutive_rejections"] == 0
        finally:
            await rt.close()

    asyncio.run(run())
