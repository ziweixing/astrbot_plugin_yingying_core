"""Offline tests for Batch C: Tavily dual-version compat, DeepSeek web search/fetch, capabilities & settings."""

import asyncio
import importlib
import json
import sys
from types import ModuleType, SimpleNamespace

import aiohttp
from astrbot_plugin_yingying_core.adapters.web_reading import (
    WebReading,
    describe_web_search,
)
from astrbot_plugin_yingying_core.assembly_plugin import assemble_plugin_mvp0
from test_f2_memory_tool import scripted_http
from test_f3_native_kb import configured
from test_l1_l2_life import add_candidate, decision
from test_m2_plugin_memory import profile as m2_profile
from test_m3x_qq_native import construct
from test_n1_n2_exploration import reply, tool
from test_settings_view import setup_view


def test_tavily_supports_v429_and_v430_paths_and_maps_import_failure(monkeypatch):
    legacy_mod = ModuleType("astrbot.core.tools.web_search_tools")
    new_mod = ModuleType("astrbot.core.astr_agent_runtime.tools.web_search_tools")
    calls = []

    async def legacy_search(settings, payload):
        calls.append(("v429-search", payload["query"]))
        return [SimpleNamespace(url="https://v429.test/a", title="Legacy", snippet="s429")]

    async def legacy_extract(settings, payload):
        calls.append(("v429-extract", payload["urls"][0]))
        return [{"url": payload["urls"][0], "raw_content": "v429 body", "images": []}]

    async def new_search(settings, payload):
        calls.append(("v430-search", payload["query"]))
        return [SimpleNamespace(url="https://v430.test/a", title="New", snippet="s430")]

    async def new_extract(settings, payload):
        calls.append(("v430-extract", payload["urls"][0]))
        return [{"url": payload["urls"][0], "raw_content": "v430 body", "images": []}]

    legacy_mod._tavily_search, legacy_mod._tavily_extract = legacy_search, legacy_extract
    new_mod._tavily_search, new_mod._tavily_extract = new_search, new_extract

    async def run():
        # 1. v4.29.4 path works cleanly
        monkeypatch.setitem(sys.modules, "astrbot.core.tools.web_search_tools", legacy_mod)
        adapter = WebReading({"websearch_tavily_key": ["k-legacy"]}, lambda: 100)
        res_old = await adapter.search("q1")
        page_old = await adapter.read("https://v429.test/a")
        assert res_old["status"] == "ok" and res_old["results"][0]["url"] == "https://v429.test/a"
        assert page_old["status"] == "ok" and page_old["content"] == "v429 body"

        # 2. v4.30.0 path works when legacy path raises ModuleNotFoundError
        monkeypatch.setitem(sys.modules, "astrbot.core.tools.web_search_tools", None)
        monkeypatch.setitem(
            sys.modules,
            "astrbot.core.astr_agent_runtime.tools.web_search_tools",
            new_mod,
        )
        res_new = await adapter.search("q2")
        page_new = await adapter.read("https://v430.test/a")
        assert res_new["status"] == "ok" and res_new["results"][0]["url"] == "https://v430.test/a"
        assert page_new["status"] == "ok" and page_new["content"] == "v430 body"
        assert calls == [
            ("v429-search", "q1"),
            ("v429-extract", "https://v429.test/a"),
            ("v430-search", "q2"),
            ("v430-extract", "https://v430.test/a"),
        ]

        # 3. Search-only module (missing _tavily_extract)
        search_only = ModuleType("astrbot.core.astr_agent_runtime.tools.web_search_tools")
        search_only._tavily_search = new_search
        monkeypatch.setitem(
            sys.modules,
            "astrbot.core.astr_agent_runtime.tools.web_search_tools",
            search_only,
        )
        caps = adapter.capabilities()
        assert caps["search_ready"] is True and caps["extract_ready"] is False
        assert caps["missing_reason"] == "extract_unavailable"
        unavail = await adapter.read("https://v430.test/a")
        assert unavail["status"] == "unavailable" and unavail["error"] == "ExtractUnavailable"

        # 4. Both paths missing -> structured error, never uncaught ModuleNotFoundError
        monkeypatch.setitem(
            sys.modules, "astrbot.core.astr_agent_runtime.tools.web_search_tools", None
        )
        err_search = await adapter.search("q3")
        err_read = await adapter.read("https://v430.test/a")
        assert err_search["status"] == "error" and err_search["results"] == []
        assert err_read["status"] == "error" and err_read["error"] == "ModuleNotFoundError"
        assert adapter.capabilities()["missing_reason"] == "host_tool_unavailable"

    asyncio.run(run())


def test_deepseek_real_host_tools_search_select_fetch_and_life_evidence(
    tmp_path, monkeypatch
):
    host_tools = importlib.import_module(
        "astrbot.core.astr_agent_runtime.tools.web_search_tools"
    )
    requests = []

    class FakeResp:
        def __init__(self, status, payload):
            self.status = status
            self._payload = payload

        async def __aenter__(self):
            return self

        async def __aexit__(self, *_):
            return False

        async def json(self):
            return self._payload

        async def text(self):
            return json.dumps(self._payload, ensure_ascii=False)

    class FakeSession:
        def __init__(self, **kwargs):
            pass

        async def __aenter__(self):
            return self

        async def __aexit__(self, *_):
            return False

        def post(self, url, *, json=None, headers=None):
            requests.append((url, json, headers.get("Authorization")))
            if url.endswith("/v1/tools/search"):
                return FakeResp(
                    200,
                    {
                        "results": [
                            {
                                "title": "关隘志",
                                "url": "https://ds.example.test/pass",
                                "summary": "DeepSeek 搜索摘要：雁门关在晋北。",
                            }
                        ]
                    },
                )
            if url.endswith("/v1/tools/fetch"):
                return FakeResp(
                    200,
                    {
                        "title": "雁门关详考",
                        "content": "# 雁门关\n正文来自 DeepSeek 提取工具。",
                    },
                )
            raise AssertionError(f"unexpected endpoint {url}")

    # Force fallback to v4.30.0 real path.
    monkeypatch.setitem(sys.modules, "astrbot.core.tools.web_search_tools", None)

    async def run():
        runtime, plugin, _, _ = await configured(tmp_path, monkeypatch, memory=True)
        # Re-assemble web_reading with real DeepSeek config to verify assembly + Life flow.
        profile_path = tmp_path / "profile-ds.json"
        (tmp_path / "persona").write_text("trusted fixture persona", encoding="utf-8")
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
        p = m2_profile(
            tmp_path,
            version="mvp0-plugin-m2-v1",
            owned_scope="official/100001/group/200002",
            isolation="existing_instance",
        )
        profile_path.write_text(p.model_dump_json(), encoding="utf-8")
        ds_context = SimpleNamespace(
            get_config=lambda umo=None: {
                "provider_settings": {
                    "web_search": True,
                    "websearch_provider": "deepseek",
                    "websearch_deepseek_key": "ds-fixture-key",
                }
            },
            get_platform_inst=lambda _: None,
            get_all_stars=lambda: [],
            get_all_providers=lambda: [],
        )
        asm_runtime, *_ = assemble_plugin_mvp0(ds_context, profile_path)
        assert asm_runtime.web_reading is not None
        assert asm_runtime.web_reading.provider == "deepseek"
        assert asm_runtime.web_reading.capabilities() == {
            "provider": "deepseek",
            "search_ready": True,
            "extract_ready": True,
            "missing_reason": None,
        }
        asm_runtime.repository.close()

        # Wire WebReading into active Life exploration runtime.
        await add_candidate(runtime, plugin)
        runtime.web_reading = WebReading(
            {
                "web_search": True,
                "websearch_provider": "deepseek",
                "websearch_deepseek_key": "ds-fixture-key",
            },
            runtime.clock,
            host_context=runtime,
        )
        ready = decision("ready", "雁门关")
        ready["content"] = json.dumps(
            {"action": "ready", "query": "雁门关", "source": "web", "next_review_at": None},
            ensure_ascii=False,
        )
        calls = scripted_http(
            monkeypatch,
            [
                reply("雁门关历史作用"),
                ready,
                tool("web_search", "query", "雁门关历史", "ds-s1"),
                tool("web_open", "url", "https://ds.example.test/pass", "ds-r1"),
                {"role": "assistant", "content": "看过雁门关详考，要点已明确"},
                decision("later"),
            ],
        )
        llm_session_cls = aiohttp.ClientSession

        class RoutedSession:
            def __init__(self, **kwargs):
                self._kwargs = kwargs
                self._llm = None
                self._ds = None

            async def __aenter__(self):
                return self

            async def __aexit__(self, *args):
                if self._llm is not None:
                    await self._llm.__aexit__(*args)
                return False

            def post(self, url, **kwargs):
                if url.startswith("https://api.deepseek.com/v1/tools/"):
                    self._ds = FakeSession(**self._kwargs)
                    return self._ds.post(url, **kwargs)
                self._llm = llm_session_cls(**self._kwargs)
                return self._llm.post(url, **kwargs)

        monkeypatch.setattr(host_tools.aiohttp, "ClientSession", RoutedSession)
        assert runtime.life.schedule_exploration()
        assert await runtime.life.run_next()
        assert await runtime.life.run_next()
        assert await runtime.life.run_next()

        task = runtime.repository.connection.execute(
            "SELECT * FROM yy_tasks WHERE origin='desire'"
        ).fetchone()
        assert task["state"] == "succeeded"
        # Verify search summary vs fetched full page and source URL recorded in evidence payload.
        ev = runtime.repository.connection.execute(
            "SELECT e.payload_ref FROM yy_task_steps s JOIN yy_evidence e ON e.id=s.result_ref WHERE s.task_id=?",
            (task["id"],),
        ).fetchone()
        archived = json.loads(runtime.payloads.read(ev[0], scope=task["scope"]))
        assert archived["observation"]["searches"][0]["provider"] == "deepseek"
        assert archived["observation"]["results"][0]["url"] == "https://ds.example.test/pass"
        assert archived["observation"]["results"][0]["title"] == "关隘志"
        assert "DeepSeek 提取工具" in archived["observation"]["results"][0]["content"]
        assert "ds-fixture-key" not in json.dumps(calls, ensure_ascii=False)
        # Scope isolation: reading from wrong scope must raise.
        try:
            runtime.payloads.read(ev[0], scope="official/app-1/group/other-group")
            raise AssertionError("expected scope isolation failure")
        except Exception:
            pass
        assert requests[0][2] == "Bearer ds-fixture-key"
        assert requests[1][0].endswith("/v1/tools/fetch")

        # Failure recovery: a search-only / failing web task marks failed without crashing subsequent conversation turns.
        monkeypatch.setattr(host_tools.DeepSeekFetchWebPageTool, "call", None)
        assert runtime.web_reading.capabilities()["extract_ready"] is False
        # Normal conversation ingress + reply still proceeds cleanly.
        from test_m3x_qq_native import event as official_event

        scripted_http(
            monkeypatch,
            [{"role": "assistant", "content": "网页故障不影响正常聊天呀。"}],
        )
        sent = []
        await plugin.ingress_event(official_event("after-web-err", sent))
        assert await runtime.run_next()
        send_res = await runtime.send_next()
        assert send_res is not None and send_res["state"] == "submitted"
        seg_text = runtime.repository.connection.execute(
            "SELECT text FROM yy_speech_segments WHERE speech_id=?",
            (send_res["id"],),
        ).fetchone()[0]
        assert "网页故障不影响正常聊天呀" in seg_text

    asyncio.run(run())


def test_deepseek_error_timeout_empty_search_only_and_settings_overview(
    tmp_path, monkeypatch
):
    host_tools = importlib.import_module(
        "astrbot.core.astr_agent_runtime.tools.web_search_tools"
    )
    monkeypatch.setitem(sys.modules, "astrbot.core.tools.web_search_tools", None)

    async def timeout_search(self, context, **kwargs):  # noqa: ARG001
        raise TimeoutError("ds timed out")

    async def empty_fetch(self, context, **kwargs):  # noqa: ARG001
        return "Error: DeepSeek fetch does not return any content."

    monkeypatch.setattr(host_tools.DeepSeekWebSearchTool, "call", timeout_search)
    monkeypatch.setattr(host_tools.DeepSeekFetchWebPageTool, "call", empty_fetch)

    async def run():
        adapter = WebReading(
            {
                "web_search": True,
                "websearch_provider": "deepseek",
                "websearch_deepseek_key": ["secret-ds-key"],
            },
            lambda: 456,
        )
        err = await adapter.search("test timeout")
        assert err["status"] == "error" and err["error"] == "TimeoutError"
        assert "secret-ds-key" not in json.dumps(err)

        empty = await adapter.read("https://ds.example.test/empty")
        assert empty["status"] == "no_content" and empty["provider"] == "deepseek"

        # Missing config never throws.
        unconfigured = WebReading(
            {"web_search": True, "websearch_provider": "deepseek"},
            lambda: 789,
        )
        assert (await unconfigured.search("x"))["status"] == "unavailable"
        assert (await unconfigured.read("https://ds.example.test/x"))["status"] == "unavailable"
        assert unconfigured.capabilities()["missing_reason"] == "missing_api_key"

    asyncio.run(run())

    # Settings overview preserves backward-compatible "tavily" key and adds "web_search".
    active, _, _, _, platform = construct(tmp_path, monkeypatch)
    try:
        path = tmp_path / "profile.json"
        core, load, _ = setup_view(path, enabled=True)
        core.context.get_platform_inst = lambda _: platform
        core.context.get_config = lambda umo=None: {
            "provider_settings": {
                "web_search": True,
                "websearch_provider": "deepseek",
                "websearch_deepseek_key": ["protected-ds-key"],
            },
            "provider": [
                {
                    "provider_source_id": "provider",
                    "model": "host-suggested-model",
                    "api_key": "protected-host-key",
                }
            ],
        }
        active.web_reading = WebReading(
            {
                "web_search": True,
                "websearch_provider": "deepseek",
                "websearch_deepseek_key": ["protected-ds-key"],
            },
            active.clock,
        )
        active.state = "ready"
        core.runtime = active
        snapshot = load()
        assert snapshot["tavily"] == {
            "enabled": True,
            "selected": False,
            "configured": False,
            "loaded": False,
        }
        assert snapshot["web_search"] == {
            "enabled": True,
            "provider": "deepseek",
            "supported": True,
            "configured": True,
            "loaded": True,
            "search_ready": True,
            "extract_ready": True,
            "missing_reason": None,
        }
        assert "protected-ds-key" not in json.dumps(snapshot)
        assert (
            describe_web_search({"web_search": False})["missing_reason"]
            == "web_search_disabled"
        )
        assert (
            describe_web_search(
                {"web_search": True, "websearch_provider": "brave"}
            )["missing_reason"]
            == "unsupported_provider"
        )
    finally:
        active.repository.close()
