"""Offline tests for Batch E: host TTS binding, real Record chain, fallbacks, cleanup & recovery."""

import asyncio
import base64
import tempfile
from pathlib import Path
from types import SimpleNamespace

from astrbot.core.message.components import Plain, Record
from astrbot_plugin_yingying_core.adapters.host_tts import MAX_VOICE_BYTES
from astrbot_plugin_yingying_core.adapters.qq_accounts import OneBotIngress
from astrbot_plugin_yingying_core.adapters.qq_official_inbound import OfficialQQIngress
from astrbot_plugin_yingying_core.qq_expression import resolve_adapter_capabilities
from baseline_replay import (
    ReplayHarness,
    load_fixture,
    make_official_event,
    make_onebot_event,
)
from test_f2_memory_tool import scripted_http
from test_lifecycle import plugin_class

_MINIMAL_WAV = b"RIFF\x24\x00\x00\x00WAVEfmt \x10\x00\x00\x00\x01\x00\x01\x00\x80>\x00\x00\x00}\x00\x00\x02\x00\x10\x00data\x00\x00\x00\x00"


def _set_event_umo(ev, umo: str):
    type(ev).unified_msg_origin = property(lambda s: umo)
    return ev


async def _setup_assembled_voice_harness(
    tmp_path,
    monkeypatch,
    *,
    tts_lookup,
    chain_factory_native=True,
):
    fixture = load_fixture()
    harness = ReplayHarness(tmp_path / "voice_e2e", fixture)
    try:
        runtime, plugin = await harness.start(
            enable_napcat=True,
            napcat_groups=("group-456",),
            napcat_m4_groups=("group-456",),
            multi_segment_delivery_enabled=True,
            qq_voice_enabled=True,
        )
        # Re-attach production context hooks for host TTS lookup and native MessageChain output.
        from astrbot_plugin_yingying_core.adapters.host_tts import build_host_tts_synthesizer

        plugin.binding.context.get_using_tts_provider_async = tts_lookup
        runtime.transport.voice_synthesizer = build_host_tts_synthesizer(
            plugin.binding.context
        )
        if chain_factory_native:
            runtime.transport.chain_factory = runtime.transport._chain
        return harness, runtime, plugin
    except Exception:
        await harness.close()
        raise


def test_onebot_voice_file_and_bytes_synthesis_cleanup_and_capabilities(
    tmp_path, monkeypatch
):
    # Capability matrix check: verified OneBot has voice_record=True; Official QQ stays False.
    assert OneBotIngress.capabilities()["voice_record"] is True
    assert OfficialQQIngress.capabilities()["voice_record"] is False

    seen_umos = []
    created_files: list[Path] = []
    provider_mode = {"kind": "wav_file"}

    class FakeTTSProvider:
        async def get_audio(self, text: str):
            if provider_mode["kind"] == "wav_file":
                p = Path(tempfile.gettempdir()) / f"yy_tts_test_{len(created_files)}.wav"
                p.write_bytes(_MINIMAL_WAV)
                created_files.append(p)
                return str(p)
            if provider_mode["kind"] == "mp3_bytes":
                return b"ID3\x03\x00\x00\x00\x00\x00\x0a" + b"\x00" * 16
            if provider_mode["kind"] == "bad_txt":
                p = Path(tempfile.gettempdir()) / f"yy_tts_bad_{len(created_files)}.txt"
                p.write_text("not audio", encoding="utf-8")
                created_files.append(p)
                return str(p)
            if provider_mode["kind"] == "oversized":
                p = Path(tempfile.gettempdir()) / f"yy_tts_big_{len(created_files)}.wav"
                p.write_bytes(_MINIMAL_WAV + (b"\x00" * MAX_VOICE_BYTES))
                created_files.append(p)
                return str(p)
            raise RuntimeError("tts backend offline")

    async def get_tts(umo=None):
        seen_umos.append(umo)
        if provider_mode["kind"] == "none":
            return None
        return FakeTTSProvider()

    async def run():
        harness, runtime, plugin = await _setup_assembled_voice_harness(
            tmp_path, monkeypatch, tts_lookup=get_tts
        )
        try:
            db = runtime.repository.connection
            assert (
                resolve_adapter_capabilities(
                    plugin.binding, "napcat/bot-2/group/group-456"
                )["voice_record"]
                is True
            )
            assert (
                resolve_adapter_capabilities(
                    plugin.binding, "official/app-123/group/group-456"
                )["voice_record"]
                is False
            )

            # 1. File path returned by host TTS -> real Record.fromFileSystem + temp file deleted after send
            sent_chains = []

            def make_ob(mid, text_body, *, actor="member-a", fail=False, umo="napcat:GroupMessage:group-456"):
                ev = make_onebot_event(
                    mid,
                    harness.event_sends,
                    client=harness.onebot_client,
                    actor=actor,
                    text=text_body,
                    directed=True,
                    fail=fail,
                    clock=harness.clock,
                )
                orig_send = ev.send

                async def capture_send(msg):
                    sent_chains.append((mid, msg))
                    await orig_send(msg)

                ev.send = capture_send
                if umo is not None:
                    _set_event_umo(ev, umo)
                else:
                    type(ev).unified_msg_origin = property(lambda s: None)
                return ev

            harness.http.push_text("晚安，早点休息哦。")
            await plugin.ingress_event(make_ob("v-wav-1", "用语音和我说晚安，带文字"))
            await harness.drain()
            res1 = await runtime.send_next()
            assert res1["state"] == "submitted"
            assert seen_umos[-1] == "napcat:GroupMessage:group-456"
            chain1 = sent_chains[-1][1]
            rec1 = next(c for c in chain1.chain if isinstance(c, Record))
            plain1 = next(c for c in chain1.chain if isinstance(c, Plain))
            assert rec1.file.startswith("file://")
            assert "memory://" not in rec1.file
            assert Path(rec1.path).suffix == ".wav"
            assert plain1.text == "晚安，早点休息哦。"
            assert not created_files[-1].exists()
            assert (
                db.execute(
                    "SELECT delivery_mode, media_state FROM yy_speech_expression WHERE speech_id=?",
                    (res1["id"],),
                ).fetchone()[:]
                == ("voice_with_text", "submitted")
            )

            # 2. Bytes returned by host TTS + observed yy_channel_sessions UMO lookup when live event lacks UMO
            provider_mode["kind"] = "mp3_bytes"
            harness.http.push_text("这段是字节流语音。")
            await plugin.ingress_event(
                make_ob("v-bytes-1", "发一条语音念给我听", umo=None)
            )
            await harness.drain()
            res2 = await runtime.send_next()
            assert res2["state"] == "submitted"
            assert seen_umos[-1] == "napcat:GroupMessage:group-456"
            rec2 = next(c for c in sent_chains[-1][1].chain if isinstance(c, Record))
            assert rec2.file.startswith("base64://")
            decoded = base64.b64decode(rec2.file.removeprefix("base64://"))
            assert decoded.startswith(b"ID3")

            # 3. Pre-submit fallbacks + immediate cleanup of invalid/oversized temp files
            for kind, expected_reason in [
                ("bad_txt", "VOICE_FORMAT_UNSUPPORTED"),
                ("oversized", "VOICE_TOO_LARGE"),
                ("none", "VOICE_PROVIDER_UNAVAILABLE"),
                ("raise", "VOICE_SYNTHESIS_FAILED"),
            ]:
                provider_mode["kind"] = kind
                files_before = len(created_files)
                harness.http.push_text(f"回退测试 {kind}")
                await plugin.ingress_event(make_ob(f"v-fb-{kind}", "用语音回复我"))
                await harness.drain()
                res_fb = await runtime.send_next()
                assert res_fb["state"] == "submitted"
                fb_chain = sent_chains[-1][1]
                assert not any(isinstance(c, Record) for c in fb_chain.chain)
                assert any(isinstance(c, Plain) for c in fb_chain.chain)
                assert (
                    db.execute(
                        "SELECT media_state, media_fallback_reason FROM yy_speech_expression WHERE speech_id=?",
                        (res_fb["id"],),
                    ).fetchone()[:]
                    == ("fallback_text", expected_reason)
                )
                for p in created_files[files_before:]:
                    assert not p.exists()

            # 4. Missing trusted UMO -> falls back cleanly with VOICE_ROUTE_UNAVAILABLE
            provider_mode["kind"] = "wav_file"
            with runtime.repository.transaction() as tx:
                tx.execute("DELETE FROM yy_channel_sessions WHERE scope=?", ("napcat/bot-2/group/group-456",))
            harness.http.push_text("没有 UMO 时回退文字。")
            await plugin.ingress_event(make_ob("v-no-umo", "用语音回复我", umo=None))
            await harness.drain()
            res_noumo = await runtime.send_next()
            assert res_noumo["state"] == "submitted"
            assert not any(isinstance(c, Record) for c in sent_chains[-1][1].chain)
            assert (
                db.execute(
                    "SELECT media_state, media_fallback_reason FROM yy_speech_expression WHERE speech_id=?",
                    (res_noumo["id"],),
                ).fetchone()[:]
                == ("fallback_text", "VOICE_ROUTE_UNAVAILABLE")
            )

            # 5. Official QQ (voice_record=False) keeps safe fallback & never calls TTS provider
            tts_calls_before = len(seen_umos)
            harness.http.push_text("官方 QQ 安全退回文字。")
            await plugin.ingress_event(
                make_official_event(
                    "v-off-fallback",
                    harness.event_sends,
                    client=harness.official_client,
                    text="发一条语音回复我",
                    directed=True,
                    clock=harness.clock,
                )
            )
            await harness.drain()
            res_off = await runtime.send_next()
            assert res_off["state"] == "submitted"
            assert len(seen_umos) == tts_calls_before
            assert (
                db.execute(
                    "SELECT media_fallback_reason FROM yy_speech_expression WHERE speech_id=?",
                    (res_off["id"],),
                ).fetchone()[0]
                == "VOICE_CAPABILITY_UNAVAILABLE"
            )
        finally:
            await harness.close()

    asyncio.run(run())


def test_voice_final_check_revocation_cleanup_and_post_submit_uncertain_recovery(
    tmp_path, monkeypatch
):
    created_files: list[Path] = []

    class FakeTTSProvider:
        async def get_audio(self, text: str):  # noqa: ARG002
            p = Path(tempfile.gettempdir()) / f"yy_tts_recov_{len(created_files)}.wav"
            p.write_bytes(_MINIMAL_WAV)
            created_files.append(p)
            return str(p)

    async def get_tts(umo=None):  # noqa: ARG001
        return FakeTTSProvider()

    async def run():
        harness, runtime, plugin = await _setup_assembled_voice_harness(
            tmp_path, monkeypatch, tts_lookup=get_tts
        )
        try:
            db = runtime.repository.connection

            # 1. Timeout during send after synthesis -> uncertain, no duplicate text, temp file deleted, recover() does NOT resend!
            harness.http.push_text("超时状态不要自动补发。")
            ev_to = make_onebot_event(
                "v-timeout-1",
                harness.event_sends,
                client=harness.onebot_client,
                text="发一条语音",
                directed=True,
                fail=True,
                clock=harness.clock,
            )
            _set_event_umo(ev_to, "napcat:GroupMessage:group-456")
            await plugin.ingress_event(ev_to)
            await harness.drain()

            sends_before = len(harness.event_sends)
            res_to = await runtime.send_next()
            assert res_to["state"] == "uncertain"
            assert len(harness.event_sends) == sends_before + 1
            assert not created_files[-1].exists()
            assert (
                db.execute(
                    "SELECT media_state FROM yy_speech_expression WHERE speech_id=?",
                    (res_to["id"],),
                ).fetchone()[0]
                == "uncertain"
            )
            # Recover/reopen runtime -> uncertain voice speech MUST stay uncertain and never auto-resend!
            await runtime.close()
            runtime2, binding2, deletions2, _ = __import__(
                "astrbot_plugin_yingying_core.assembly_plugin", fromlist=["assemble_plugin_mvp0"]
            ).assemble_plugin_mvp0(plugin.binding.context, harness.workdir / "profile.json")
            await runtime2.start(
                deletion_manifest=deletions2, legacy_writers_stopped=True, take_over=True
            )
            assert await runtime2.send_next() is None
            assert (
                runtime2.repository.connection.execute(
                    "SELECT state FROM yy_speeches WHERE id=?", (res_to["id"],)
                ).fetchone()[0]
                == "uncertain"
            )
            runtime2.transport.voice_synthesizer = __import__(
                "astrbot_plugin_yingying_core.adapters.host_tts",
                fromlist=["build_host_tts_synthesizer"],
            ).build_host_tts_synthesizer(plugin.binding.context)

            # 2. Scope revoked right before send (final_check fails after synthesis) -> send blocked AND temp file deleted!
            sends_before_rev = len(harness.event_sends)
            harness.http.push_text("撤权拦截。")
            ev_rev = make_onebot_event(
                "v-revoked-before-send",
                harness.event_sends,
                client=harness.onebot_client,
                text="用语音念给我听",
                directed=True,
                clock=harness.clock,
            )
            _set_event_umo(ev_rev, "napcat:GroupMessage:group-456")
            # Re-register event in new runtime2
            plugin2 = plugin_class().__new__(plugin_class())
            plugin2.runtime, plugin2.binding = runtime2, binding2
            await plugin2.ingress_event(ev_rev)
            await runtime2.run_next()
            rev_num = runtime2.repository.connection.execute(
                "SELECT binding_revision FROM yy_m3x_scopes WHERE scope=?",
                ("napcat/bot-2/group/group-456",),
            ).fetchone()[0]
            runtime2.revoke_m3x_scope(
                scope="napcat/bot-2/group/group-456", expected_revision=rev_num
            )
            files_before_rev = len(created_files)
            assert await runtime2.send_next() is None
            assert len(harness.event_sends) == sends_before_rev
            for p in created_files[files_before_rev:]:
                assert not p.exists()
            await runtime2.close()
        finally:
            await harness.close()

    asyncio.run(run())
