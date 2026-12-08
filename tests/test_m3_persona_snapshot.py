"""Offline contract tests for selected native persona snapshots."""

import asyncio
import hashlib
import json
from types import SimpleNamespace

import pytest
from astrbot_plugin_yingying_core.adapters.persona_snapshot import load_persona_snapshot
from astrbot_plugin_yingying_core.assembly_plugin import assemble_plugin_mvp0
from astrbot_plugin_yingying_core.contracts import Actor
from astrbot_plugin_yingying_core.store import StoreError
from test_m2_plugin_memory import profile
from test_plugin_mvp0 import fake_http


class Manager:
    def __init__(self):
        self.data = {}
        self.calls = []

    def get_persona_v3_by_id(self, identity):
        self.calls.append(identity)
        return self.data.get(identity)


def candidate(tmp_path, text="persona one", **updates):
    (tmp_path / "persona").write_text(text, encoding="utf-8")
    args = {
        "version": "mvp0-plugin-m3-v1",
        "persona_source": "manager",
        "persona_source_id": "chosen",
        "persona_sha256": hashlib.sha256(text.encode()).hexdigest(),
    }
    args.update(updates)
    return profile(tmp_path, **args)


def test_m3_manager_exact_id_digest_and_immutable_snapshot(tmp_path):
    manager = Manager()
    manager.data = {
        "first": {"name": "first", "prompt": "wrong"},
        "chosen": {"name": "chosen", "prompt": "persona one"},
    }
    p = candidate(tmp_path)
    first = load_persona_snapshot(SimpleNamespace(persona_manager=manager), p)
    assert (
        first.text == "persona one"
        and first.source_id == "manager:chosen"
        and manager.calls == ["chosen"]
    )
    assert first.version == "manager:chosen:" + first.digest
    manager.data["chosen"]["prompt"] = "persona two"
    assert first.text == "persona one"
    next_snapshot = load_persona_snapshot(
        SimpleNamespace(persona_manager=manager), p
    )
    assert (
        next_snapshot.text == "persona two" and first.version != next_snapshot.version
    )


def test_m3_missing_manager_requires_explicit_hash_pinned_fallback(tmp_path):
    p = candidate(tmp_path)
    with pytest.raises(StoreError, match="M3_PERSONA_UNAVAILABLE"):
        load_persona_snapshot(SimpleNamespace(), p)
    fallback = candidate(tmp_path, persona_snapshot_fallback=True)
    snap = load_persona_snapshot(SimpleNamespace(), fallback)
    assert snap.source_id == "fallback:chosen" and snap.text == "persona one"
    (tmp_path / "persona").write_text("tampered", encoding="utf-8")
    assert load_persona_snapshot(SimpleNamespace(), fallback).text == "tampered"


def test_m3_assembly_reads_current_persona_and_injects_one_copy(tmp_path, monkeypatch):
    async def run():
        manager = Manager()
        manager.data["chosen"] = {"name": "chosen", "prompt": "persona one"}
        p = candidate(
            tmp_path, owned_scope="fixture/123/group/456", isolation="existing_instance"
        )
        (tmp_path / "delete").write_text("[]", encoding="utf-8")
        (tmp_path / "connection").write_text(
            json.dumps(
                {
                    "provider_id": "provider",
                    "model": "deepseek-flash",
                    "endpoint": "https://fixture.example/v1/chat/completions",
                    "api_key": "fixture-key",
                    "timeout_seconds": 10,
                }
            ),
            encoding="utf-8",
        )
        path = tmp_path / "profile.json"
        path.write_text(p.model_dump_json(), encoding="utf-8")
        context = SimpleNamespace(persona_manager=manager)
        runtime, _, manifest, _ = assemble_plugin_mvp0(context, path)
        assert runtime.persona_source_id == "manager:chosen"
        await runtime.start(deletion_manifest=manifest, legacy_writers_stopped=True)
        calls = fake_http(monkeypatch)
        actor = Actor(platform_instance="fixture", account_id="member", kind="member")
        manager.data["chosen"]["prompt"] = "persona two"
        await runtime.accept(
            scope=p.owned_scope,
            actor=actor,
            external_id="one",
            text="question",
            directed=True,
        )
        assert await runtime.run_next()
        assert len(calls) == 1 and [
            m["content"] for m in calls[0]["messages"] if m["role"] == "system"
        ] == ["persona two"]
        stored = json.loads(
            runtime.repository.connection.execute(
                "SELECT request_json FROM yy_run_requests"
            ).fetchone()[0]
        )
        assert (
            stored["packet"]["persona_version"] == "manager:chosen:" + hashlib.sha256(b"persona two").hexdigest()
            and stored["packet"]["persona_version"] != "runtime-bound"
        )
        await runtime.close()

    asyncio.run(run())


def test_m3_manager_wrong_id_never_uses_other_persona_or_fallback(tmp_path):
    manager = Manager()
    manager.data["chosen"] = {"name": "other", "prompt": "persona one"}
    p = candidate(tmp_path, persona_snapshot_fallback=True)
    with pytest.raises(StoreError, match="M3_PERSONA_INVALID"):
        load_persona_snapshot(SimpleNamespace(persona_manager=manager), p)


def test_m3_inflight_request_keeps_frozen_persona_after_manager_edit(
    tmp_path, monkeypatch
):
    from astrbot_plugin_yingying_core.adapters import plugin_http

    async def run():
        manager = Manager()
        manager.data["chosen"] = {"name": "chosen", "prompt": "persona one"}
        p = candidate(
            tmp_path, owned_scope="fixture/123/group/456", isolation="existing_instance"
        )
        (tmp_path / "delete").write_text("[]", encoding="utf-8")
        (tmp_path / "connection").write_text(
            json.dumps(
                {
                    "provider_id": "provider",
                    "model": "deepseek-flash",
                    "endpoint": "https://fixture.example/v1/chat/completions",
                    "api_key": "fixture-key",
                    "timeout_seconds": 10,
                }
            ),
            encoding="utf-8",
        )
        path = tmp_path / "profile.json"
        path.write_text(p.model_dump_json(), encoding="utf-8")
        runtime, _, manifest, _ = assemble_plugin_mvp0(
            SimpleNamespace(persona_manager=manager), path
        )
        await runtime.start(deletion_manifest=manifest, legacy_writers_stopped=True)
        entered, release = asyncio.Event(), asyncio.Event()
        payloads = []

        class Response:
            status = 200

            def __init__(self):
                self.content = self

            async def __aenter__(self):
                entered.set()
                await release.wait()
                return self

            async def __aexit__(self, *_):
                return False

            async def read(self, _):
                return json.dumps(
                    {
                        "model": "deepseek-flash",
                        "usage": {"total_tokens": 25},
                        "choices": [
                            {"message": {"role": "assistant", "content": "ok"}}
                        ],
                    }
                ).encode()

        class Client:
            def __init__(self, **_):
                pass

            async def __aenter__(self):
                return self

            async def __aexit__(self, *_):
                return False

            def post(self, endpoint, *, json, headers, allow_redirects):
                payloads.append(json)
                return Response()

        monkeypatch.setattr(plugin_http.aiohttp, "ClientSession", Client)
        actor = Actor(platform_instance="fixture", account_id="member", kind="member")
        await runtime.accept(
            scope=p.owned_scope,
            actor=actor,
            external_id="one",
            text="question",
            directed=True,
        )
        task = asyncio.create_task(runtime.run_next())
        await entered.wait()
        manager.data["chosen"]["prompt"] = "persona two"
        release.set()
        assert await task
        assert [
            m["content"] for m in payloads[0]["messages"] if m["role"] == "system"
        ] == ["persona one"]
        request = json.loads(
            runtime.repository.connection.execute(
                "SELECT request_json FROM yy_run_requests"
            ).fetchone()[0]
        )
        assert (
            request["packet"]["persona_version"] == "manager:chosen:" + p.persona_sha256
        )
        await runtime.close()

    asyncio.run(run())


def test_m3_profile_does_not_open_older_profiles_or_memory_by_default(tmp_path):
    from pydantic import ValidationError

    p = candidate(tmp_path)
    assert p.memory_enabled is False and p.memory_maintenance_limit == 0
    with pytest.raises(ValidationError, match="M3_PERSONA_SOURCE_REQUIRED"):
        candidate(tmp_path, version="mvp0-plugin-m2-v1")
    with pytest.raises(ValidationError, match="M3_PERSONA_SOURCE_INVALID"):
        candidate(tmp_path, persona_source="file")
