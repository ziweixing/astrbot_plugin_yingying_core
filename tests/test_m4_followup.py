import asyncio
import json
import pytest
from astrbot_plugin_yingying_core.m4 import M4_INSTRUCTION
from test_m4_runtime import configured, ordinary
from test_m3x_qq_native import event, drain


def test_sent_proactive_is_available_to_next_direct_reply(tmp_path, monkeypatch):
    async def run():
        marker = "已发出的独特主动发言：我建议选择紫色方案"
        runtime, plugin, calls, sent = await configured(
            tmp_path,
            monkeypatch,
            decision={"speak": True, "text": marker, "desire": None},
        )
        try:
            await plugin.ingress_event(ordinary("cue", [], "这个方案你有什么建议？"))
            await drain(runtime)
            assert (await runtime.send_next())["state"] == "submitted" and len(
                sent
            ) == 1
            followup = event("followup", [])
            followup.get_message_str = lambda: "你刚才的建议是什么？"
            await plugin.ingress_event(followup)
            await drain(runtime)
            assert len(calls) == 2
            messages = json.dumps(calls[1]["messages"], ensure_ascii=False)
            assert marker in messages, "SENT_PROACTIVE_MISSING_FROM_NEXT_CONTEXT"
            assert "未确认送达的发言" in messages
            assert "[本地发送记录" not in messages
            assert M4_INSTRUCTION not in messages and '"speak"' not in messages
        finally:
            await plugin.terminate()

    asyncio.run(run())


def test_sent_proactive_does_not_leak_to_other_group_or_private(tmp_path, monkeypatch):
    async def run():
        marker = "仅群A可见的主动发言"
        runtime, plugin, calls, sent = await configured(
            tmp_path,
            monkeypatch,
            decision={"speak": True, "text": marker, "desire": None},
        )
        try:
            await plugin.ingress_event(ordinary("cue", [], "你有什么建议？"))
            await drain(runtime)
            assert (await runtime.send_next())["state"] == "submitted"
            for identity, kwargs in [
                ("other-group", {"group": "group-789"}),
                ("private", {"private": True}),
            ]:
                await plugin.ingress_event(event(identity, [], **kwargs))
                await drain(runtime)
                assert marker not in json.dumps(
                    calls[-1]["messages"], ensure_ascii=False
                )
                assert (await runtime.send_next())["state"] == "submitted"
            await plugin.ingress_event(event("same-group", []))
            await drain(runtime)
            assert marker in json.dumps(calls[-1]["messages"], ensure_ascii=False)
        finally:
            await plugin.terminate()

    asyncio.run(run())


@pytest.mark.parametrize("speak", [False, True])
def test_silence_or_unsubmitted_draft_is_not_history(tmp_path, monkeypatch, speak):
    async def run():
        marker = "尚未发送的主动草稿"
        runtime, plugin, calls, sent = await configured(
            tmp_path,
            monkeypatch,
            decision={"speak": speak, "text": marker if speak else "", "desire": None},
        )
        try:
            await plugin.ingress_event(ordinary("cue", [], "你有什么建议？"))
            await drain(runtime)
            # A queued draft has not crossed the transport boundary.
            await plugin.ingress_event(event("followup", []))
            await drain(runtime)
            assert len(calls) == 2 and marker not in json.dumps(
                calls[1]["messages"], ensure_ascii=False
            )
            assert not sent
        finally:
            await plugin.terminate()

    asyncio.run(run())


def test_proactive_history_is_removed_with_source_evidence(tmp_path, monkeypatch):
    async def run():
        marker = "来源已撤销的主动发言"
        runtime, plugin, calls, _ = await configured(
            tmp_path,
            monkeypatch,
            decision={"speak": True, "text": marker, "desire": None},
        )
        try:
            await plugin.ingress_event(ordinary("cue", [], "你有什么建议？"))
            await drain(runtime)
            assert (await runtime.send_next())["state"] == "submitted"
            source = runtime.repository.connection.execute(
                "SELECT id,scope,revision FROM yy_evidence WHERE external_id='cue'"
            ).fetchone()
            await runtime.evidence.tombstone(
                command_id="delete-cue",
                scope=source["scope"],
                evidence_id=source["id"],
                expected_revision=source["revision"],
            )
            await plugin.ingress_event(event("after-delete", []))
            await drain(runtime)
            assert marker not in json.dumps(calls[-1]["messages"], ensure_ascii=False)
        finally:
            await plugin.terminate()

    asyncio.run(run())


def test_unknown_send_stays_out_of_history_but_visible_as_own_context(
    tmp_path, monkeypatch
):
    async def run():
        marker = "状态不明的主动发言"
        runtime, plugin, calls, sent = await configured(
            tmp_path,
            monkeypatch,
            decision={"speak": True, "text": marker, "desire": None},
            fail=True,
        )
        try:
            await plugin.ingress_event(ordinary("cue", [], "你有什么建议？"))
            await drain(runtime)
            assert (await runtime.send_next())["state"] == "uncertain" and len(
                sent
            ) == 1
            await plugin.ingress_event(event("followup", []))
            await drain(runtime)
            messages = calls[-1]["messages"]
            assistant_turns = [
                m for m in messages if m.get("role") == "assistant"
            ]
            assert all(
                marker not in (m.get("content") or "") for m in assistant_turns
            )
            assert any(
                m.get("role") == "user"
                and "你（盈盈）最近发过的话" in (m.get("content") or "")
                and marker in (m.get("content") or "")
                and "已提交未确认送达" in (m.get("content") or "")
                for m in messages
            )
        finally:
            await plugin.terminate()

    asyncio.run(run())


def test_changed_persona_version_excludes_old_proactive_history(tmp_path, monkeypatch):
    async def run():
        marker = "旧人格版本主动发言"
        runtime, plugin, calls, _ = await configured(
            tmp_path,
            monkeypatch,
            decision={"speak": True, "text": marker, "desire": None},
        )
        try:
            await plugin.ingress_event(ordinary("cue", [], "你有什么建议？"))
            await drain(runtime)
            assert (await runtime.send_next())["state"] == "submitted"
            from dataclasses import replace

            previous = runtime.persona_loader()
            runtime.persona_loader = lambda: replace(previous, text="new persona", version="fixture-new-version")
            await plugin.ingress_event(event("followup", []))
            await drain(runtime)
            messages = calls[-1]["messages"]
            assistant_turns = [
                m for m in messages if m.get("role") == "assistant"
            ]
            assert all(
                marker not in (m.get("content") or "") for m in assistant_turns
            )
        finally:
            await plugin.terminate()

    asyncio.run(run())
