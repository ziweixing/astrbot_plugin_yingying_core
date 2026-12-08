"""Offline acceptance tests for 06 Batch A: local old-image retrieval & on-demand web verification."""

from __future__ import annotations

import asyncio
import json
from pathlib import Path
from types import SimpleNamespace

from PIL import Image

from astrbot_plugin_yingying_core.activity_view import (
    read_turn_diagnostics,
    read_turn_waterfall,
)
from astrbot_plugin_yingying_core.adapters.native_kb import NativeKnowledge
from astrbot_plugin_yingying_core.adapters.web_reading import WebReading
from astrbot_plugin_yingying_core.contracts import (
    ContextPacket,
    EvidenceRef,
    ModelRequest,
)
from astrbot_plugin_yingying_core.image_search import (
    backfill_image_index,
    search_chat_images,
    sync_image_index_for_evidence,
)
from astrbot_plugin_yingying_core.memory.evidence import Evidence
from astrbot_plugin_yingying_core.memory_reset import run_offline_reset
from astrbot_plugin_yingying_core.store import Repository, StoreError
from test_f1_accounts import CLIENT
from test_f2_memory_tool import scripted_http
from test_images_m1 import image_fixture, inspect, setup
from test_m3x_qq_native import drain
from test_n1_n2_exploration import tool


def _assistant(content: str) -> dict:
    return {"role": "assistant", "content": content}


def _decision_payload(intent: str, *, speak: bool = True, emotion: str = "平静") -> dict:
    return {
        "role": "assistant",
        "content": json.dumps(
            {
                "speak": speak,
                "intent": intent,
                "motivation": "回应话题",
                "emotion": emotion,
                "desire": None,
                "share_action": None,
                "share_next_at": None,
                "wait": None,
            },
            ensure_ascii=False,
        ),
    }


def _make_screenshot(path: Path, color=(40, 80, 120), size=(800, 1200)):
    img = Image.new("RGB", size, color)
    img.save(path, format="PNG")
    return type("Image", (), {"file": str(path), "url": None})()


def _onebot(
    message_id: str,
    sent: list,
    *,
    text: str = "你好",
    actor: str = "user-napcat-1",
    group: str = "group-456",
    bot: str = "bot-2",
    directed: bool = True,
    images: tuple = (),
):
    Plain = type("Plain", (), {"text": text})
    At = type("At", (), {"qq": bot})
    chain = [*images, Plain()]
    if directed:
        chain.append(At())

    async def send(self, value):
        sent.append((message_id, value))

    cls = type(
        "AiocqhttpMessageEvent",
        (),
        {
            "__module__": "astrbot.core.platform.sources.aiocqhttp.aiocqhttp_message_event",
            "get_platform_id": lambda s: "napcat",
            "get_self_id": lambda s: bot,
            "get_sender_id": lambda s: actor,
            "get_sender_name": lambda s: "群友甲",
            "get_group_id": lambda s: group,
            "get_message_type": lambda s: SimpleNamespace(name="GROUP_MESSAGE"),
            "get_messages": lambda s: list(chain),
            "get_message_str": lambda s: text,
            "message_obj": SimpleNamespace(message_id=message_id),
            "bot": CLIENT,
            "send": send,
            "is_stopped": lambda s: False,
            "stop_event": lambda s: setattr(s, "stopped", True),
            "set_extra": lambda s, k, v: None,
        },
    )
    obj = cls()
    obj.stopped = False
    return obj


async def _flush_sends(runtime):
    while await runtime.send_next() is not None:
        pass


def test_black_christ_observed_34_messages_back_and_short_cjk_replay(tmp_path, monkeypatch):
    async def run():
        first, _, _ = image_fixture(tmp_path / "news.png", monkeypatch)
        Image.new("RGB", (800, 1200), (20, 40, 80)).save(tmp_path / "news.png", format="PNG")
        runtime, plugin = await setup(tmp_path, monkeypatch, memory=True)
        db = runtime.repository.connection

        # Attach a YanYun KB containing the distractor "黑财神".
        runtime.native_kb = NativeKnowledge(
            SimpleNamespace(
                knowledge_base_manager=SimpleNamespace(
                    get_kb_by_name=lambda name: SimpleNamespace(name=name)
                ),
                retrieve_knowledge=lambda *a, **kw: None,
            ),
            ["yanyun"],
            runtime.clock,
        )
        runtime.release_profile = runtime.release_profile.model_copy(
            update={"native_kb_names": ("yanyun",)}
        )

        class StubWeb:
            def __init__(self):
                self.search_calls = 0

            def capabilities(self):
                return {"provider": "deepseek", "search_ready": True, "extract_ready": True}

            async def search(self, query):
                self.search_calls += 1
                return {"status": "ok", "provider": "deepseek", "results": []}

            async def read(self, url):
                return {"status": "no_content", "provider": "deepseek"}

        web = StubWeb()
        runtime.web_reading = web

        sends: list[tuple] = []
        news_evt = _onebot("msg-news", sends, text="看这篇新闻截图", images=(first,))
        await plugin.ingress_event(news_evt)
        old_row = db.execute(
            "SELECT i.id, e.id AS eid, e.revision, e.scope FROM yy_images i "
            "JOIN yy_evidence e ON e.id=i.evidence_id WHERE e.external_id='msg-news'"
        ).fetchone()
        assert old_row is not None
        from astrbot_plugin_yingying_core.images import OVERVIEW

        scripted_http(
            monkeypatch,
            [
                inspect(old_row["id"], question=OVERVIEW),
                _assistant("新闻截图标题为埃斯基普拉斯黑基督圣像，属危地马拉宗教新闻，不是游戏角色。"),
                _assistant("看到这张危地马拉黑基督新闻图了。"),
            ],
        )
        await drain(runtime)
        await _flush_sends(runtime)

        # Verify 2-char Chinese substring query ("基督") hits via bigram index while trigram skips it.
        source_now = db.execute(
            "SELECT * FROM yy_evidence WHERE external_id='msg-news'"
        ).fetchone()
        short_payload, short_rows, short_refs = search_chat_images(
            db,
            runtime.payloads,
            scope=old_row["scope"],
            source=dict(source_now),
            query="基督",
            now_ms=runtime.clock(),
        )
        assert short_payload["status"] == "local_hit"
        assert short_rows and short_rows[0]["id"] == old_row["id"]
        assert short_payload["matches"][0]["source_type"] == "observed_image"
        assert "埃斯基普拉斯黑基督" in short_payload["matches"][0]["image_observation_excerpt"]
        assert short_payload["matches"][0]["image_metadata"]["screenshot_hint"] is True
        assert short_refs

        # Send 34 intervening messages so msg-news is far outside the 8-message recent window.
        for idx in range(34):
            ev = _onebot(f"gap-{idx}", sends, text=f"闲聊过渡消息 {idx}")
            await plugin.ingress_event(ev)
        db.execute("UPDATE yy_jobs SET state='cancelled' WHERE state='pending'")

        # Unquoted question mentioning "黑基督" must recover the old image locally with 0 vision & 0 web calls.
        ask_calls = scripted_http(
            monkeypatch,
            [
                tool("search_chat_images", "query", "黑基督", "img-find-1"),
                _assistant("前面第34条前的截图是危地马拉埃斯基普拉斯黑基督新闻，不是燕云里的黑财神。"),
            ],
        )
        ask_evt = _onebot("ask-black-christ", sends, text="黑基督是不是燕云的黑财神？")
        await plugin.ingress_event(ask_evt)
        await drain(runtime)
        await _flush_sends(runtime)

        assert web.search_calls == 0
        # Only 2 HTTP calls for ask_evt: decision+tool call, then final answer (no vision call!).
        assert len(ask_calls) == 2
        assert all(call["model"] != "vision-fixture" for call in ask_calls)
        tool_names = [t["function"]["name"] for t in ask_calls[0]["tools"]]
        assert "search_chat_images" in tool_names
        assert "web_search" in tool_names
        assert ask_calls[1]["messages"][-1]["role"] == "tool"
        tool_result = json.loads(ask_calls[1]["messages"][-1]["content"])
        assert tool_result["status"] == "local_hit"
        assert tool_result["matches"][0]["distance_messages"] >= 34
        assert "埃斯基普拉斯" in sends[-1][1]

        # Activity diagnostics must distinguish local_hit vs mounted_only web.
        job_row = db.execute(
            "SELECT j.id FROM yy_jobs j JOIN yy_evidence e ON e.id=j.payload_ref WHERE e.external_id='ask-black-christ'"
        ).fetchone()
        diag = read_turn_diagnostics(runtime, scope=old_row["scope"], limit=5)
        ask_turn = next(t for t in diag["turns"] if t["job_id"] == job_row["id"])
        assert ask_turn["verification"]["image_search_status"] == "local_hit"
        assert ask_turn["verification"]["web_status"] == "mounted_only"
        wf = read_turn_waterfall(runtime, scope=old_row["scope"], limit=5)
        ask_wf = next(w for w in wf if w["job_id"] == job_row["id"])
        assert (
            ask_wf["stages"]["decision_and_model"]["verification"]["image_search_status"]
            == "local_hit"
        )

        # Replay of a ModelRequest holding retrieved_image_ids succeeds while active, fails STALE_CONTEXT after tombstone.
        replay_req = ModelRequest(
            command_id="conversation:replay-ok",
            purpose="chat",
            profile="m2-chat-v1",
            provider_id=runtime.provider_id,
            model=runtime.model,
            packet=ContextPacket(
                scope=old_row["scope"],
                actor_id="napcat/user-napcat-1",
                persona_version="p1",
                state_revision=1,
                kb_revision="not_verified",
                evidence_refs=(EvidenceRef(id=old_row["eid"], revision=old_row["revision"]),),
                retrieved_image_ids=(old_row["id"],),
                messages=tuple(ask_calls[1]["messages"]),
                token_estimate=200,
            ),
            output_cap=256,
            deadline=runtime.clock() + 30000,
            root_task=job_row["id"],
        )
        scripted_http(monkeypatch, [_assistant("重放成功")])
        _, replay_res = await runtime._run_conversation_rounds(
            replay_req,
            job=dict(db.execute("SELECT * FROM yy_jobs WHERE id=?", (job_row["id"],)).fetchone()),
            source=dict(
                db.execute("SELECT * FROM yy_evidence WHERE external_id='ask-black-christ'").fetchone()
            ),
            identity_snapshot=None,
            admission_check=None,
        )
        assert replay_res.content == "重放成功"

        await Evidence(runtime.repository, runtime.clock).tombstone_roots(
            command_id="tombstone-news",
            scope=old_row["scope"],
            roots=((old_row["eid"], old_row["revision"]),),
        )
        assert not db.execute("SELECT 1 FROM yy_image_metadata WHERE image_id=?", (old_row["id"],)).fetchone()
        assert not db.execute("SELECT 1 FROM yy_image_search_fts WHERE image_id=?", (old_row["id"],)).fetchone()
        assert not db.execute("SELECT 1 FROM yy_image_search_bigrams WHERE image_id=?", (old_row["id"],)).fetchone()

        try:
            await runtime._run_conversation_rounds(
                replay_req,
                job=dict(db.execute("SELECT * FROM yy_jobs WHERE id=?", (job_row["id"],)).fetchone()),
                source=dict(
                    db.execute("SELECT * FROM yy_evidence WHERE external_id='ask-black-christ'").fetchone()
                ),
                identity_snapshot=None,
                admission_check=None,
            )
            raise AssertionError("Expected STALE_CONTEXT on deleted retrieved image replay")
        except StoreError as exc:
            assert exc.code == "STALE_CONTEXT"

        await plugin.terminate()

    asyncio.run(run())


def test_black_christ_unobserved_34_messages_back_on_demand_vision_and_cap(tmp_path, monkeypatch):
    async def run():
        first, _, _ = image_fixture(tmp_path / "unseen1.png", monkeypatch)
        _make_screenshot(tmp_path / "unseen1.png", (15, 25, 35), (800, 1280))
        runtime, plugin = await setup(tmp_path, monkeypatch, memory=True)
        db = runtime.repository.connection

        sends: list[tuple] = []
        ev1 = _onebot("unseen-news", sends, text="刚发了新闻截图", images=(first,))
        scripted_http(monkeypatch, [_assistant("收到")])
        await plugin.ingress_event(ev1)
        await drain(runtime)
        await _flush_sends(runtime)

        img1 = db.execute(
            "SELECT i.id, e.id AS eid FROM yy_images i JOIN yy_evidence e ON e.id=i.evidence_id WHERE e.external_id='unseen-news'"
        ).fetchone()

        ev2 = _onebot(
            "unseen-other",
            sends,
            text="另一张表情",
            images=(_make_screenshot(tmp_path / "unseen2.png", (100, 100, 100), (160, 160)),),
        )
        scripted_http(monkeypatch, [_assistant("好的")])
        await plugin.ingress_event(ev2)
        await drain(runtime)
        await _flush_sends(runtime)
        img2 = db.execute(
            "SELECT i.id, e.id AS eid FROM yy_images i JOIN yy_evidence e ON e.id=i.evidence_id WHERE e.external_id='unseen-other'"
        ).fetchone()
        assert db.execute(
            "SELECT COUNT(*) FROM yy_model_calls WHERE profile='m1-vision-v1'"
        ).fetchone()[0] == 0

        for idx in range(34):
            gap = _onebot(f"gap2-{idx}", sends, text=f"刷屏聊别的 {idx}")
            await plugin.ingress_event(gap)
        db.execute("UPDATE yy_jobs SET state='cancelled' WHERE state='pending'")

        # Round 1: search_chat_images -> unobserved_candidates_only (0 vision calls!)
        # Round 2: model selects img1 with inspect_image -> 1 vision call, observes "黑基督"
        # Round 3: model tries to also inspect img2 in same turn -> blocked by 1-per-turn cap!
        # Round 4: final text reply.
        calls = scripted_http(
            monkeypatch,
            [
                tool("search_chat_images", "query", "黑基督", "s-unseen"),
                inspect(img1["id"], question="图中新闻讲什么？"),
                _assistant("图里写的是危地马拉埃斯基普拉斯黑基督圣像游行。"),
                inspect(img2["id"], question="再看第二张"),
                _assistant("那张图就是前面提到的危地马拉黑基督新闻截图。"),
            ],
        )
        ask = _onebot("ask-unseen", sends, text="刚才那个黑基督到底是什么新闻？")
        await plugin.ingress_event(ask)
        await drain(runtime)
        await _flush_sends(runtime)

        vision_calls = [c for c in calls if c["model"] == "vision-fixture"]
        assert len(vision_calls) == 1
        assert "黑基督" in sends[-1][1]
        tool_msgs = [m for m in calls[-1]["messages"] if m["role"] == "tool"]
        assert json.loads(tool_msgs[0]["content"])["status"] == "unobserved_candidates_only"
        assert json.loads(tool_msgs[1]["content"])["status"] == "observed"
        assert json.loads(tool_msgs[2]["content"])["status"] == "historical_vision_limit_reached"

        diag = read_turn_diagnostics(runtime, limit=5)
        ask_job = db.execute(
            "SELECT j.id FROM yy_jobs j JOIN yy_evidence e ON e.id=j.payload_ref WHERE e.external_id='ask-unseen'"
        ).fetchone()
        turn_diag = next(t for t in diag["turns"] if t["job_id"] == ask_job["id"])
        assert turn_diag["verification"]["image_search_status"] == "vision_inspected"

        await plugin.terminate()

    asyncio.run(run())


def test_negative_isolation_cross_group_cross_account_and_deleted_images(tmp_path, monkeypatch):
    async def run():
        first, _, _ = image_fixture(tmp_path / "iso.png", monkeypatch)
        _make_screenshot(tmp_path / "iso.png", (10, 20, 30), (800, 1000))
        runtime, plugin = await setup(
            tmp_path,
            monkeypatch,
            memory=True,
            profile_extra={
                "additional_qq_accounts": [
                    {
                        "platform_instance": "napcat",
                        "self_account": "bot-2",
                        "groups": ["group-456", "group-other"],
                        "m4_groups": ["group-456", "group-other"],
                    },
                    {
                        "platform_instance": "napcat",
                        "self_account": "bot-3",
                        "groups": ["group-456"],
                        "m4_groups": ["group-456"],
                    },
                ]
            },
        )
        db = runtime.repository.connection
        sends: list[tuple] = []

        from astrbot_plugin_yingying_core.images import OVERVIEW

        # 1) Image in other group under same bot
        ev_other_group = _onebot("other-grp", sends, group="group-other", text="群外新闻", images=(first,))
        await plugin.ingress_event(ev_other_group)
        og_img = db.execute(
            "SELECT i.id FROM yy_images i JOIN yy_evidence e ON e.id=i.evidence_id WHERE e.external_id='other-grp'"
        ).fetchone()[0]
        scripted_http(monkeypatch, [inspect(og_img, question=OVERVIEW), _assistant("其他群的黑基督截图"), _assistant("记了")])
        await drain(runtime)
        await _flush_sends(runtime)

        # 2) Image in same group under other bot account
        ev_other_bot = _onebot("other-bot", sends, bot="bot-3", group="group-456", text="别的号看的", images=(first,))
        await plugin.ingress_event(ev_other_bot)
        ob_img = db.execute(
            "SELECT i.id FROM yy_images i JOIN yy_evidence e ON e.id=i.evidence_id WHERE e.external_id='other-bot'"
        ).fetchone()[0]
        scripted_http(monkeypatch, [inspect(ob_img, question=OVERVIEW), _assistant("三号机看到的黑基督"), _assistant("收到")])
        await drain(runtime)
        await _flush_sends(runtime)

        # 3) Tombstoned image inside target group/bot must never hit
        ev_del = _onebot("deleted-own", sends, bot="bot-2", group="group-456", text="稍后删", images=(first,))
        await plugin.ingress_event(ev_del)
        del_img = db.execute(
            "SELECT i.id FROM yy_images i JOIN yy_evidence e ON e.id=i.evidence_id WHERE e.external_id='deleted-own'"
        ).fetchone()[0]
        scripted_http(monkeypatch, [inspect(del_img, question=OVERVIEW), _assistant("同群的黑基督截图"), _assistant("好的")])
        await drain(runtime)
        await _flush_sends(runtime)
        del_row = db.execute(
            "SELECT id, revision, scope FROM yy_evidence WHERE external_id='deleted-own'"
        ).fetchone()
        await Evidence(runtime.repository, runtime.clock).tombstone_roots(
            command_id="del-own",
            scope=del_row["scope"],
            roots=((del_row["id"], del_row["revision"]),),
        )

        # 4) Current anchor message in group-456 / bot-2
        anchor = _onebot("anchor-456", sends, bot="bot-2", group="group-456", text="在吗")
        scripted_http(monkeypatch, [_assistant("在的")])
        await plugin.ingress_event(anchor)
        await drain(runtime)
        await _flush_sends(runtime)

        source_456 = dict(db.execute("SELECT * FROM yy_evidence WHERE external_id='anchor-456'").fetchone())
        res_payload, res_rows, _ = search_chat_images(
            db,
            runtime.payloads,
            scope="napcat/bot-2/group/group-456",
            source=source_456,
            query="黑基督",
            now_ms=runtime.clock(),
        )
        assert res_payload["status"] == "no_match" and res_rows == []
        await plugin.terminate()

    asyncio.run(run())


def test_web_verification_without_memory_guardrails_and_fast_path(tmp_path, monkeypatch):
    async def run():
        runtime, plugin = await setup(tmp_path, monkeypatch, memory=False, vision=False)
        db = runtime.repository.connection
        runtime.release_profile = runtime.release_profile.model_copy(
            update={"expression_fast_path_enabled": True}
        )

        class StubWeb:
            def __init__(self, *, extract_ready=True, provider="deepseek"):
                self.searches: list[str] = []
                self.opens: list[str] = []
                self.sleep_open = 0.0
                self.extract_ready = extract_ready
                self.provider = provider
                self.force_empty = False

            def capabilities(self):
                return {
                    "provider": self.provider,
                    "search_ready": True,
                    "extract_ready": self.extract_ready,
                }

            async def search(self, query):
                self.searches.append(query)
                if self.force_empty:
                    return {"status": "no_match", "provider": self.provider, "results": []}
                return {
                    "status": "ok",
                    "provider": self.provider,
                    "results": [
                        {
                            "url": "https://news.example.org/esquipulas/",
                            "title": "Black Christ of Esquipulas",
                            "snippet": "Esquipulas basilica shrine in Guatemala.",
                        }
                    ],
                }

            async def read(self, url):
                self.opens.append(url)
                if self.sleep_open:
                    await asyncio.sleep(self.sleep_open)
                return {
                    "status": "ok",
                    "provider": self.provider,
                    "url": "https://news.example.org/esquipulas",
                    "title": "Black Christ of Esquipulas",
                    "content": "Full historical article about Cristo Negro de Esquipulas.",
                }

        web = StubWeb()
        runtime.web_reading = web
        sends: list[tuple] = []

        # 1) Turn with memory=False still mounts web_search & web_open, enforces 1+1 cap!
        calls = scripted_http(
            monkeypatch,
            [
                tool("web_search", "query", "黑基督 危地马拉", "w-s1"),
                tool("web_search", "query", "另一组关键词", "w-s-cap"),
                tool("web_open", "url", "https://news.example.org/esquipulas/", "w-o1"),
                _assistant("核查到原页介绍了危地马拉埃斯基普拉斯的黑基督教堂。"),
            ],
        )
        ev = _onebot("verify-web", sends, text="帮我查下危地马拉黑基督出处")
        await plugin.ingress_event(ev)
        await drain(runtime)
        await _flush_sends(runtime)

        assert len(web.searches) == 1
        assert len(web.opens) == 1
        assert "埃斯基普拉斯" in sends[-1][1]
        tool_msgs = [m for m in calls[-1]["messages"] if m["role"] == "tool"]
        assert json.loads(tool_msgs[0]["content"])["source_type"] == "web_search_summary"
        assert json.loads(tool_msgs[1]["content"])["status"] == "web_budget_exhausted"
        assert json.loads(tool_msgs[2]["content"])["source_type"] == "web_page_excerpt"
        web_job = db.execute(
            "SELECT j.id FROM yy_jobs j JOIN yy_evidence e ON e.id=j.payload_ref WHERE e.external_id='verify-web'"
        ).fetchone()
        diag_ok = read_turn_diagnostics(runtime, limit=5)
        web_turn = next(t for t in diag_ok["turns"] if t["job_id"] == web_job["id"])
        assert web_turn["verification"]["web_status"] == "page_opened"

        # 1b) Duplicate normalized query in same turn hits cache reuse (0 extra provider calls).
        calls_dup = scripted_http(
            monkeypatch,
            [
                tool("web_search", "query", "黑基督 危地马拉", "w-d1"),
                tool("web_search", "query", "  黑基督   危地马拉 ", "w-d2"),
                _assistant("复用检索结果后直接回答。"),
            ],
        )
        ev_dup = _onebot("verify-dup", sends, text="再确认一次黑基督")
        await plugin.ingress_event(ev_dup)
        await drain(runtime)
        await _flush_sends(runtime)
        assert len(web.searches) == 2  # +1 only, not +2
        dup_tools = [m for m in calls_dup[-1]["messages"] if m["role"] == "tool"]
        assert json.loads(dup_tools[1]["content"])["reused"] is True

        # 2) Read-only search capability (extract_ready=False, Tavily) mounts only web_search, handles no_result.
        web.provider = "tavily"
        web.extract_ready = False
        web.force_empty = True
        calls_no = scripted_http(
            monkeypatch,
            [
                tool("web_search", "query", "不存在的冷门词条", "w-none"),
                _assistant("没查到可靠结果，先不乱下结论。"),
            ],
        )
        ev_no = _onebot("verify-no-match", sends, text="查个完全搜不到的词")
        await plugin.ingress_event(ev_no)
        await drain(runtime)
        await _flush_sends(runtime)
        assert [t["function"]["name"] for t in calls_no[0]["tools"]] == ["web_search"]
        no_job = db.execute(
            "SELECT j.id FROM yy_jobs j JOIN yy_evidence e ON e.id=j.payload_ref WHERE e.external_id='verify-no-match'"
        ).fetchone()
        diag_no = read_turn_diagnostics(runtime, limit=5)
        assert (
            next(t for t in diag_no["turns"] if t["job_id"] == no_job["id"])["verification"]["web_status"]
            == "no_result"
        )

        # 3) Timeout on web_open degrades gracefully with uncertainty without failing turn.
        web.provider = "deepseek"
        web.extract_ready = True
        web.force_empty = False
        web.sleep_open = 1.5
        calls_to = scripted_http(
            monkeypatch,
            [
                tool("web_search", "query", "黑基督 最新消息", "w-s2"),
                tool("web_open", "url", "https://slow.example.org/post", "w-o2"),
                _assistant("摘要有提及，不过原页加载超时，暂不确认细节。"),
            ],
        )
        from astrbot_plugin_yingying_core import conversation_verification as cv

        old_budget = cv.WEB_TOTAL_BUDGET_MS
        cv.WEB_TOTAL_BUDGET_MS = 200
        try:
            ev_to = _onebot("verify-timeout", sends, text="再打开那条慢网页核对一下")
            await plugin.ingress_event(ev_to)
            await drain(runtime)
            await _flush_sends(runtime)
        finally:
            cv.WEB_TOTAL_BUDGET_MS = old_budget
            web.sleep_open = 0.0

        to_tools = [m for m in calls_to[-1]["messages"] if m["role"] == "tool"]
        assert json.loads(to_tools[1]["content"])["status"] == "timeout"
        assert "超时" in sends[-1][1]
        to_job = db.execute(
            "SELECT j.id FROM yy_jobs j JOIN yy_evidence e ON e.id=j.payload_ref WHERE e.external_id='verify-timeout'"
        ).fetchone()
        diag_to = read_turn_diagnostics(runtime, limit=5)
        assert (
            next(t for t in diag_to["turns"] if t["job_id"] == to_job["id"])["verification"]["web_status"]
            == "timeout"
        )

        # 4) Casual single-sentence turn with tools mounted + expression_binding hits fast path & records mounted_only.
        runtime.gateway.adapter.expression_binding = SimpleNamespace(
            provider_id=runtime.provider_id, model=runtime.model
        )
        casual_calls = scripted_http(monkeypatch, [_decision_payload("早安呀！", emotion="轻快")])
        ev_casual = _onebot("casual-1", sends, text="早啊")
        await plugin.ingress_event(ev_casual)
        await drain(runtime)
        await _flush_sends(runtime)
        assert len(casual_calls) == 1
        assert sends[-1][1] == "早安呀！"
        casual_job = db.execute(
            "SELECT j.id FROM yy_jobs j JOIN yy_evidence e ON e.id=j.payload_ref WHERE e.external_id='casual-1'"
        ).fetchone()
        assert db.execute(
            "SELECT 1 FROM yy_audit WHERE entity_id=? AND reason_code='EXPRESSION_FAST_PATH'",
            (casual_job["id"],),
        ).fetchone()
        diag_casual = read_turn_diagnostics(runtime, limit=5)
        casual_diag = next(t for t in diag_casual["turns"] if t["job_id"] == casual_job["id"])
        assert casual_diag["verification"]["web_status"] == "mounted_only"
        assert casual_diag["verification"]["events"] == []

        await plugin.terminate()

    asyncio.run(run())


def test_migration_064_to_065_backfill_resumable_reset_and_query_plan(tmp_path):
    db_path = tmp_path / "upgrade.db"
    mig_dir = Path(__file__).resolve().parent.parent / "migrations"
    pre065 = tmp_path / "migs_064"
    pre065.mkdir()
    for p in sorted(mig_dir.glob("[0-9][0-9][0-9]_*.sql")):
        if int(p.name.split("_", 1)[0]) <= 64:
            (pre065 / p.name).write_text(p.read_text(encoding="utf-8"), encoding="utf-8")

    repo = Repository(db_path)
    repo.migrate(now_ms=1000, directory=pre065)
    scope = "napcat/bot-2/group/group-1"
    actor_json = json.dumps({"platform_instance": "napcat", "account_id": "u1", "kind": "member"})
    with repo.transaction() as conn:
        for idx, (ev_id, obs_json, msg_text, status) in enumerate(
            [
                (
                    "ev-1",
                    json.dumps(
                        {"k": {"status": "observed", "observation": "埃斯基普拉斯黑基督圣像"}},
                        ensure_ascii=False,
                    ),
                    "老新闻",
                    "active",
                ),
                ("ev-2", "{}", "未识读截图", "active"),
                (
                    "ev-3",
                    json.dumps(
                        {"k": {"status": "observed", "observation": "已删除图片"}},
                        ensure_ascii=False,
                    ),
                    "删除前",
                    "deleted",
                ),
            ],
            start=1,
        ):
            conn.execute(
                "INSERT INTO yy_evidence ("
                "id, revision, created_at, updated_at, kind, scope, visibility, actor_id, "
                "occurred_at, external_id, adapter_event_id, payload_ref, digest, status, "
                "source_type, ingest_seq, actor_json, quoted_sources_json, priority_hint"
                ") VALUES(?,1,1000,1000,'message',?,'scope','napcat/u1',?,?,?,?,?,'active','onebot',?,?,?,0)",
                (ev_id, scope, 1000 + idx, f"ext-{idx}", None, f"pay-{idx}", f"h{idx}", idx, actor_json, "[]"),
            )
            if status != "active":
                conn.execute("UPDATE yy_evidence SET status=? WHERE id=?", (status, ev_id))
            conn.execute(
                "INSERT INTO yy_payloads(id, revision, created_at, updated_at, scope, owner_evidence_id, text, digest, status) "
                "VALUES(?,1,1000,1000,?,?,?,?,'active')",
                (f"pay-{idx}", scope, ev_id, msg_text, f"d-{idx}"),
            )
            img_buf = tmp_path / f"i{idx}.png"
            Image.new("RGB", (800, 1200), (10, 20, 30)).save(img_buf, format="PNG")
            conn.execute(
                "INSERT INTO yy_images VALUES(?,?,0,'{\"kind\":\"message\"}',?,'dig'||?,?)",
                (f"img-{idx}", ev_id, img_buf.read_bytes(), idx, obs_json),
            )

    # Upgrade 064 -> 065 and verify idempotent re-run & integrity.
    repo.migrate(now_ms=2000)
    repo.migrate(now_ms=3000)
    assert repo.connection.execute("PRAGMA integrity_check").fetchall()[0][0] == "ok"
    assert repo.connection.execute("PRAGMA foreign_key_check").fetchall() == []

    # Resumable backfill 1 row at a time across checkpoints.
    with repo.transaction() as conn:
        step1 = backfill_image_index(conn, now_ms=4000, batch_size=1, max_batches=1)
    assert step1["processed"] == 1 and step1["completed"] is False
    with repo.transaction() as conn:
        step2 = backfill_image_index(conn, now_ms=4001, batch_size=1, max_batches=1)
    assert step2["processed"] == 1
    with repo.transaction() as conn:
        step3 = backfill_image_index(conn, now_ms=4002, batch_size=1)
    assert step3["completed"] is True and step3["total_processed"] == 2
    assert not repo.connection.execute("SELECT 1 FROM yy_image_metadata WHERE image_id='img-3'").fetchone()

    # Check query plans use indexes rather than scanning yy_images.
    plan_bg = repo.connection.execute(
        "EXPLAIN QUERY PLAN SELECT image_id FROM yy_image_search_bigrams WHERE scope=? AND token='基督' ORDER BY ingest_seq DESC LIMIT 10",
        (scope,),
    ).fetchall()
    plan_bg_text = " ".join(str(r[-1]) for r in plan_bg)
    assert "INDEX" in plan_bg_text or "PRIMARY KEY" in plan_bg_text
    assert "SCAN yy_images" not in plan_bg_text

    plan_unobs = repo.connection.execute(
        "EXPLAIN QUERY PLAN SELECT image_id FROM yy_image_metadata WHERE scope=? AND has_observation=0 ORDER BY ingest_seq DESC LIMIT 40",
        (scope,),
    ).fetchall()
    plan_unobs_text = " ".join(str(r[-1]) for r in plan_unobs)
    assert "idx_yy_image_metadata_scope_unobserved" in plan_unobs_text

    # Offline memory reset clears indexed image rows at or below cutoff_seq.
    repo.close()
    summary = run_offline_reset(db_path, command_id="reset-065", cutoff_seq=3, now=5000)
    assert summary["cutoff_seq"] >= 3
    check_repo = Repository(db_path)
    assert check_repo.connection.execute("SELECT COUNT(*) FROM yy_image_metadata").fetchone()[0] == 0
    assert check_repo.connection.execute("SELECT COUNT(*) FROM yy_image_search_fts").fetchone()[0] == 0
    assert check_repo.connection.execute("SELECT COUNT(*) FROM yy_image_search_bigrams").fetchone()[0] == 0
    check_repo.close()
