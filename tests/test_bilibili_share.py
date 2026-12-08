"""Bilibili share cards: extraction, observation scheduling, and in-conversation reply."""

import asyncio
import json
import sys
from types import SimpleNamespace

import pytest
from astrbot_plugin_yingying_core.adapters.bilibili_video import VideoPage
from astrbot_plugin_yingying_core.adapters.qq_accounts import (
    OneBotIngress,
    _bilibili_share,
)
from astrbot_plugin_yingying_core.delivery import Receipt, SpeechRequest
from astrbot_plugin_yingying_core.platform_visit import MessageShareQueue
from astrbot_plugin_yingying_core.store import StoreError
from test_m3x import ACTOR, KEY, SCOPE, setup as m3x_setup
from test_model_invocation import invocation as invocation
from test_runtime_integration import configured as configured

FAKE_CLIENT = object()
CARD = {
    "app": "com.tencent.miniapp_01",
    "prompt": "[QQ小程序]带你用187秒回顾燕云主线剧情",
    "meta": {"detail_1": {"title": "哔哩哔哩", "desc": "带你用187秒回顾燕云主线剧情", "qqdocurl": "https://b23.tv/TNHPCnD"}},
}


def _card_part(obj, *, as_dict=False):
    # The host Json component stores an already-parsed dict (components.py:879).
    data = obj if as_dict else json.dumps(obj, ensure_ascii=False)
    return type("Json", (), {"data": data})()


def test_bilibili_share_extraction_variants():
    for as_dict in (False, True):
        assert _bilibili_share(_card_part(CARD, as_dict=as_dict)) == {
            "url": "https://b23.tv/TNHPCnD",
            "title": "带你用187秒回顾燕云主线剧情",
        }
    other = json.loads(json.dumps(CARD))
    other["meta"]["detail_1"]["qqdocurl"] = "https://example.taobao.com/x"
    assert _bilibili_share(_card_part(other)) is None
    assert _bilibili_share(_card_part(other, as_dict=True)) is None
    assert _bilibili_share(type("Json", (), {"data": "{broken"})) is None
    assert _bilibili_share(type("Plain", (), {"data": None})) is None


def test_onebot_resolve_injects_share_text(monkeypatch):
    event_module = "astrbot.core.platform.sources.aiocqhttp.aiocqhttp_message_event"
    platform_module = "astrbot.core.platform.sources.aiocqhttp.aiocqhttp_platform_adapter"
    monkeypatch.setitem(sys.modules, event_module, SimpleNamespace(__file__=__file__))
    monkeypatch.setitem(sys.modules, platform_module, SimpleNamespace(__file__=__file__))
    platform = type(
        "Platform",
        (),
        {
            "__module__": platform_module,
            "get_client": lambda s: FAKE_CLIENT,
            "meta": lambda s: SimpleNamespace(id="aiocqhttp"),
        },
    )()
    binding = OneBotIngress(
        SimpleNamespace(get_platform_inst=lambda _: platform),
        SimpleNamespace(platform_instance="aiocqhttp", self_account="bot", groups={"group-openid"}),
    )
    At = type("At", (), {"qq": "bot"})
    Event = type(
        "AiocqhttpMessageEvent",
        (),
        {
            "__module__": event_module,
            "get_platform_id": lambda s: "aiocqhttp",
            "get_message_type": lambda s: SimpleNamespace(name="GROUP_MESSAGE"),
            "get_group_id": lambda s: "group-openid",
            "get_sender_id": lambda s: "member-openid",
            "get_self_id": lambda s: "bot",
            "get_messages": lambda s: [_card_part(CARD, as_dict=True), At()],
            "get_message_str": lambda s: "",
            "get_sender_name": lambda s: "宋麒麟",
            "message_obj": SimpleNamespace(message_id="share-1", raw_message={}),
            "bot": FAKE_CLIENT,
        },
    )
    incoming = binding.resolve(Event())
    assert incoming["bilibili_shares"] == (
        {"url": "https://b23.tv/TNHPCnD", "title": "带你用187秒回顾燕云主线剧情"},
    )
    assert "[哔哩哔哩分享]" in incoming["text"] and "TNHPCnD" in incoming["text"]


def test_resolve_bvid_direct_and_short_link(monkeypatch):
    async def run():
        from astrbot_plugin_yingying_core.adapters.bilibili_video import BilibiliVideo

        platform = BilibiliVideo("cookie.json", "3690998980937921")
        assert (
            await platform.resolve_bvid("https://www.bilibili.com/video/BV1uVH56jEFf/?p=1")
            == "BV1uVH56jEFf"
        )
        assert await platform.resolve_bvid("https://example.com/BV1uVH56jEFf") is None

        class FakeResponse:
            url = "https://www.bilibili.com/video/BV1uVH56jEFf/"

        class FakeClient:
            def __init__(self, *args, **kwargs):
                pass

            async def __aenter__(self):
                return self

            async def __aexit__(self, *args):
                return False

            async def get(self, url):
                assert url == "https://b23.tv/TNHPCnD"
                return FakeResponse()

        import astrbot_plugin_yingying_core.adapters.bilibili_video as video_module

        del video_module
        monkeypatch.setitem(
            sys.modules, "httpx", SimpleNamespace(AsyncClient=FakeClient)
        )
        assert await platform.resolve_bvid("https://b23.tv/TNHPCnD") == "BV1uVH56jEFf"

    asyncio.run(run())


class FakeBilibili:
    uid = "3690998980937921"

    def __init__(self):
        self.verify_count = 0
        self.page_count = 0
        self.media_windows = []
        self.transcript = {
            "status": "observed",
            "language": "ai-zh",
            "cues": 3,
            "covers_seconds": [0.0, 180.0],
            "text": "第一句。第二句。第三句。",
            "truncated": False,
        }

    async def verify(self):
        self.verify_count += 1

    async def resolve_bvid(self, url):
        return "BV1uVH56jEFf" if "b23.tv" in url else None

    async def read_page(self, bvid, *, page=1):
        self.page_count += 1
        return VideoPage(
            bvid=bvid,
            aid=1,
            cid=page + 1,
            title="带你用187秒回顾燕云主线剧情",
            description="回顾",
            author_uid=3,
            author_name="利维坦mY",
            published_at=4,
            part_title=f"P{page}",
            duration=546.0,
            page=page,
        )

    async def read_transcript(self, bvid, cid):
        return self.transcript

    async def read_media(self, page, *, options, decoder):
        self.media_windows.append((options["start"], options["end"]))
        return None


async def _share_receive(runtime, *, external_id="share-1", text=None):
    return await runtime.accept(
        scope=SCOPE,
        actor=ACTOR,
        external_id=external_id,
        text=text or "[哔哩哔哩分享]《回顾》 https://b23.tv/SHARE1",
        directed=True,
        m3x_route={
            "account": KEY,
            "source_id": external_id,
            "target": "group-openid",
            "binding_revision": 1,
            "deadline": runtime.clock() + 60000,
        },
        bilibili_shares=({"url": "https://b23.tv/SHARE1", "title": "回顾"},),
    )


def _stub_media_observation(runtime):
    async def observe(request, *, item, options, admission_check=None):
        if admission_check:
            admission_check()
        return {
            "modalities": {
                "frames": {"status": "observed", "observation": "画面：黑底白字标题卡"}
            }
        }

    runtime.media.observe_media = observe


def test_share_message_is_only_queued_after_explicit_selection(configured):
    async def run():
        runtime, _, _, _ = await m3x_setup(configured, fixture=True)
        fake = FakeBilibili()
        runtime.share_visits = MessageShareQueue(runtime, fake)
        with pytest.raises(StoreError, match="INVALID_INPUT"):
            await runtime.accept(
                scope=SCOPE,
                actor=ACTOR,
                external_id="share-bad",
                text="hi",
                directed=True,
                m3x_route={
                    "account": KEY,
                    "source_id": "share-bad",
                    "target": "group-openid",
                    "binding_revision": 1,
                    "deadline": runtime.clock() + 60000,
                },
                bilibili_shares=({"url": "https://evil.example/x", "title": "x"},),
            )
        first = await _share_receive(runtime, external_id="share-1")
        second = await _share_receive(runtime, external_id="share-2")
        db = runtime.repository.connection
        assert db.execute("SELECT count(*) FROM yy_jobs WHERE kind='bilibili_share_visit'").fetchone()[0] == 0
        assert not await runtime.share_visits.run_next()
        assert fake.verify_count == fake.page_count == 0
        one, refs = _choose(runtime, first)
        two, second_refs = _choose(runtime, second)
        assert one["status"] == two["status"] == "pending"
        assert one["task_id"] == two["task_id"]
        assert {ref.id for ref in refs} == {first["evidence_id"]}
        assert {ref.id for ref in second_refs} == {first["evidence_id"], second["evidence_id"]}
        assert _choose(runtime, first, url="https://b23.tv/UNSEEN")[0]["reason"] == "VIDEO_TARGET_NOT_IN_CONTEXT"
        assert _choose(runtime, first, url="https://b23.tv.evil/SHARE1")[0]["reason"] == "VIDEO_TARGET_NOT_IN_CONTEXT"
        assert db.execute("SELECT count(*) FROM yy_jobs WHERE kind='bilibili_share_visit'").fetchone()[0] == 1
        await runtime.close()

    asyncio.run(run())


def _choose(runtime, incoming, **kwargs):
    message = runtime.evidence.get(incoming["evidence_id"], scope=SCOPE)
    return runtime.share_visits.request_observation(message, "", **kwargs)


def test_share_visit_archives_and_returns_evidence_for_normal_conversation(configured):
    async def run():
        runtime, _, _, transport = await m3x_setup(configured, fixture=True)
        fake = FakeBilibili()
        runtime.share_visits = MessageShareQueue(runtime, fake)
        _stub_media_observation(runtime)
        incoming = await _share_receive(runtime)
        selected, _ = _choose(runtime, incoming)
        task_id = selected["task_id"]
        completed = []
        runtime._resume_bilibili_conversation = lambda *args: completed.append(args)
        assert await runtime.share_visits.run_next()
        db = runtime.repository.connection
        task = db.execute(
            "SELECT state FROM yy_tasks WHERE id=?", (task_id,)
        ).fetchone()
        assert task["state"] == "succeeded"
        steps = db.execute(
            "SELECT state,operation_id FROM yy_task_steps WHERE task_id=?", (task_id,)
        ).fetchone()
        assert steps[:2] == ("succeeded", "observed")
        assert not db.execute("SELECT 1 FROM yy_speeches").fetchone()
        assert not db.execute("SELECT 1 FROM yy_jobs WHERE kind='bilibili_share'").fetchone()
        material = db.execute(
            "SELECT s.result_ref,e.scope FROM yy_task_steps s JOIN yy_evidence e ON e.id=s.result_ref WHERE s.task_id=?",
            (task_id,),
        ).fetchone()
        assert material["scope"] == SCOPE
        body_row = db.execute(
            "SELECT e.payload_ref FROM yy_task_steps s JOIN yy_evidence e ON e.id=s.result_ref WHERE s.task_id=?",
            (task_id,),
        ).fetchone()
        body = json.loads(runtime.payloads.read(body_row["payload_ref"], scope=SCOPE))
        assert body["transcript"]["text"] == "第一句。第二句。第三句。"
        assert [entry["start"] for entry in body["temporal_coverage"]["windows"]] == [
            0.0,
            172.0,
            354.0,
        ]
        assert fake.media_windows == [(0.0, 20.0), (172.0, 192.0), (354.0, 374.0)]
        note = db.execute(
            "SELECT text FROM yy_projections WHERE subject_id='yingying:reflection'"
        ).fetchone()[0]
        assert "完整字幕轨" in note and "第一句。" in note
        projection = db.execute(
            "SELECT count(*) FROM yy_projections WHERE subject_id='yingying:reflection'"
        ).fetchone()[0]
        assert projection == 1
        assert fake.page_count == 1
        assert completed == [(task_id, material["result_ref"])]
        assert not await runtime.send_next()
        assert not transport.submissions
        observed, refs = _choose(runtime, incoming)
        assert observed["status"] == "observed"
        assert observed["transcript"]["text"] == "第一句。第二句。第三句。"
        assert {ref.id for ref in refs} == {incoming["evidence_id"], material["result_ref"]}

        original = runtime.evidence.get(incoming["evidence_id"], scope=SCOPE)
        entries, refs = runtime.share_visits.conversation_observations(original, "这段怎么看")
        assert len(entries) == 1
        assert entries[0]["source"]["bvid"] == "BV1uVH56jEFf"
        assert entries[0]["transcript"]["text"] == "第一句。第二句。第三句。"
        assert {ref.id for ref in refs} == {original["id"], material["result_ref"]}
        followup = await runtime.accept(
            scope=SCOPE, actor=ACTOR, external_id="share-followup",
            text="聊聊 BV1uVH56jEFf", directed=False,
            m3x_route={
                "account": KEY, "source_id": "share-followup", "target": "group-openid",
                "binding_revision": 1, "deadline": runtime.clock() + 60000,
            },
        )
        current = runtime.evidence.get(followup["evidence_id"], scope=SCOPE)
        assert runtime.share_visits.conversation_observations(current, "聊聊 BV1LW1FzdERV") == ([], ())
        assert runtime.share_visits.conversation_observations(current, "BV1uVH56jEFf")[0] == entries
        other_scope = "qq/qq-1/group/another-group"
        assert runtime.share_visits.conversation_observations(dict(current, scope=other_scope), "BV1uVH56jEFf") == ([], ())
        await runtime.evidence.tombstone(
            command_id="recall-shared-video", scope=SCOPE,
            evidence_id=original["id"], expected_revision=original["revision"],
        )
        assert runtime.share_visits.conversation_observations(current, "BV1uVH56jEFf") == ([], ())
        await runtime.close()

    asyncio.run(run())


def test_share_visit_uses_earlier_same_scope_quote_and_respects_deadline(configured):
    async def run():
        runtime, _, _, _ = await m3x_setup(configured, fixture=True)
        runtime.share_visits = MessageShareQueue(runtime, FakeBilibili())
        original = await _share_receive(runtime)
        quote = await runtime.accept(
            scope=SCOPE, actor=ACTOR, external_id="quoted", text="看看这条视频",
            directed=True,
            m3x_route={
                "account": KEY, "source_id": "quoted", "target": "group-openid",
                "binding_revision": 1, "deadline": runtime.clock() + 60000, "reply_to": "share-1",
            },
        )
        message = runtime.evidence.get(quote["evidence_id"], scope=SCOPE)
        targets, refs = runtime.share_visits.observation_targets(message, "", include_refs=True)
        assert targets == [{"url": "https://b23.tv/SHARE1", "title": "回顾", "message_id": "share-1"}]
        assert [ref.id for ref in refs] == [original["evidence_id"]]
        selected, refs = _choose(runtime, quote)
        assert (selected["status"], selected["message_id"]) == ("pending", "share-1")
        assert {ref.id for ref in refs} == {quote["evidence_id"], original["evidence_id"]}
        assert runtime.share_visits.explicit_link_preview_status(
            SCOPE, [selected["url"]], message=message,
        )["reason"] == "PREVIEW_IN_PROGRESS"
        db = runtime.repository.connection
        db.execute("UPDATE yy_jobs SET expires_at=? WHERE payload_ref=?", (runtime.clock(), selected["task_id"]))
        assert _choose(runtime, quote)[0]["status"] == "no_data"
        assert not await runtime.share_visits.run_next()
        await runtime.evidence.tombstone(
            command_id="delete-quoted-video", scope=SCOPE,
            evidence_id=original["evidence_id"], expected_revision=1,
        )
        assert _choose(runtime, quote)[0]["reason"] == "NO_VIDEO_TARGET"
        await runtime.close()

    asyncio.run(run())


def test_plain_short_link_keeps_requested_part_and_preview_time_boundary(configured):
    async def run():
        runtime, _, _, _ = await m3x_setup(configured, fixture=True)
        fake = FakeBilibili()

        async def resolve_target(url):
            assert url == "https://b23.tv/SHARE1?p=2"
            return "BV1uVH56jEFf", 1

        fake.resolve_target = resolve_target
        runtime.share_visits = MessageShareQueue(runtime, fake)
        before = await _share_receive(runtime)
        incoming = await runtime.accept(
            scope=SCOPE, actor=ACTOR, external_id="short-p2",
            text="请看 https://b23.tv/SHARE1?p=2&spm_id_from=foo 。", directed=False,
            m3x_route={
                "account": KEY, "source_id": "short-p2", "target": "group-openid",
                "binding_revision": 1, "deadline": runtime.clock() + 60000, "reply_to": "share-1",
            },
        )
        ambiguous, refs = _choose(runtime, incoming)
        assert ambiguous["reason"] == "AMBIGUOUS_VIDEO_TARGET"
        assert {ref.id for ref in refs} == {incoming["evidence_id"], before["evidence_id"]}
        selected, _ = _choose(runtime, incoming, url="https://b23.tv/SHARE1?p=2")
        assert (selected["status"], selected["url"]) == ("pending", "https://b23.tv/SHARE1?p=2")
        before_message = runtime.evidence.get(before["evidence_id"], scope=SCOPE)
        assert runtime.share_visits.explicit_link_preview_status(
            SCOPE, [selected["url"]], message=before_message,
        )["reason"] == "PREVIEW_NOT_READY"
        assert await runtime.share_visits.run_next()
        observed, _ = _choose(runtime, incoming, url=selected["url"])
        assert observed["status"] == "observed"
        assert (observed["source"]["page"], observed["source"]["cid"]) == (2, 3)
        assert _choose(runtime, before)[0]["status"] == "pending"
        await runtime.close()

    asyncio.run(run())


def test_share_visit_unresolved_url_fails(configured):
    async def run():
        runtime, _, _, _ = await m3x_setup(configured, fixture=True)
        fake = FakeBilibili()

        async def unresolved(url):
            return None

        fake.resolve_bvid = unresolved
        runtime.share_visits = MessageShareQueue(runtime, fake)
        incoming = await _share_receive(runtime)
        _choose(runtime, incoming)
        assert await runtime.share_visits.run_next()
        assert _choose(runtime, incoming)[0]["reason"] == "BILIBILI_SHARE_UNRESOLVED"
        db = runtime.repository.connection
        task = db.execute(
            "SELECT id,state FROM yy_tasks WHERE goal LIKE '%B 站%'"
        ).fetchone()
        assert task["state"] == "failed"
        steps = db.execute(
            "SELECT operation_id FROM yy_task_steps WHERE task_id=?", (task["id"],)
        ).fetchone()
        assert steps[0] == "BILIBILI_SHARE_UNRESOLVED"
        await runtime.close()

    asyncio.run(run())


def test_share_visit_reuses_own_material_without_refetch(configured):
    async def run():
        runtime, _, _, _ = await m3x_setup(configured, fixture=True)
        fake = FakeBilibili()
        runtime.share_visits = MessageShareQueue(runtime, fake)
        _stub_media_observation(runtime)
        incoming = await _share_receive(runtime)
        task_id = _choose(runtime, incoming)[0]["task_id"]
        assert await runtime.share_visits.run_next()
        assert fake.page_count == 1
        # A legacy task can retain an observation even if its original worker did not finish.
        db = runtime.repository.connection
        db.execute(
            "UPDATE yy_tasks SET state='ready',spec_json=json_remove(spec_json,'$.observation_requested') WHERE id=?",
            (task_id,),
        )
        db.execute(
            "UPDATE yy_task_steps SET state='prepared',operation_id=NULL WHERE task_id=?",
            (task_id,),
        )
        db.execute(
            "UPDATE yy_jobs SET state='pending',due_at=? WHERE kind='bilibili_share_visit'",
            (runtime.clock(),),
        )
        assert await runtime.share_visits.run_next()
        assert fake.page_count == 1
        assert _choose(runtime, incoming)[0]["status"] == "observed"
        assert not db.execute("SELECT 1 FROM yy_speeches").fetchone()
        await runtime.close()

    asyncio.run(run())


def test_legacy_automatic_visit_is_not_replayed(configured):
    async def run():
        runtime, _, _, _ = await m3x_setup(configured, fixture=True)
        fake = FakeBilibili()
        runtime.share_visits = MessageShareQueue(runtime, fake)
        incoming = await _share_receive(runtime)
        message = runtime.evidence.get(incoming["evidence_id"], scope=SCOPE)
        target, = runtime.share_visits.observation_targets(message, "")
        old_task_id = "00000000-0000-0000-0000-000000000001"
        with runtime.repository.transaction() as conn:
            runtime.share_visits._queue_observation(
                conn, source=message, target=target, task_id=old_task_id, now=runtime.clock(),
            )
            conn.execute(
                "UPDATE yy_tasks SET spec_json=json_remove(spec_json,'$.observation_requested') WHERE id=?",
                (old_task_id,),
            )
        assert await runtime.share_visits.run_next()
        assert fake.verify_count == fake.page_count == 0
        db = runtime.repository.connection
        job = db.execute("SELECT state,reason_code FROM yy_jobs WHERE payload_ref=?", (old_task_id,)).fetchone()
        assert tuple(job) == ("cancelled", "LEGACY_PREVIEW_DISABLED")
        assert _choose(runtime, incoming)[0]["status"] == "pending"
        await runtime.close()

    asyncio.run(run())


def test_reload_suppresses_only_unsent_legacy_card_segments(configured):
    async def run():
        runtime = configured.create(segment_size=5)
        await runtime.start(deletion_manifest=(), legacy_writers_stopped=True)

        def enqueue(cause):
            return runtime.delivery.enqueue(SpeechRequest(
                command_id="speech:" + cause, scope=SCOPE, cause_id=cause, purpose="direct",
                text="1234567890", expected_conversation_revision=0, expires_at=runtime.clock() + 60_000,
            ))["id"]

        unsent = enqueue("bilibili-share:unsent")
        partial = enqueue("bilibili-share:partial")
        uncertain = enqueue("bilibili-share:uncertain")
        regular = enqueue("ingress:unrelated")
        first = runtime.delivery.claim("legacy-worker", scope=SCOPE, speech_ids={partial})
        await runtime.delivery.record_receipt(Receipt(
            command_id="old-first-receipt", attempt_id=first["attempt_id"], scope=SCOPE,
            kind="confirmed", occurred_at=runtime.clock(), platform_message_id="sent-first",
        ))
        assert runtime.delivery.claim("legacy-worker", scope=SCOPE, speech_ids={uncertain})
        await runtime.close()

        restarted = configured.create(segment_size=5)
        await restarted.start(deletion_manifest=(), legacy_writers_stopped=True)
        db = restarted.repository.connection
        assert dict(db.execute("SELECT id,state FROM yy_speeches")) == {
            unsent: "suppressed", partial: "submitted", uncertain: "uncertain", regular: "queued",
        }
        for speech, expected in {
            unsent: ("dead", "dead"), partial: ("acked", "dead"),
            uncertain: ("uncertain", "dead"), regular: ("prepared", "prepared"),
        }.items():
            rows = db.execute("SELECT state FROM yy_outbox WHERE payload_ref=? ORDER BY segment_no", (speech,))
            assert tuple(row[0] for row in rows) == expected
        await restarted.close()

    asyncio.run(run())
