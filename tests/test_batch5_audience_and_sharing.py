"""Offline contract & replay tests for Batch 5: unified audience isolation, link pre-read & autonomous sharing."""

import asyncio
import json
from datetime import datetime
from pathlib import Path
from types import SimpleNamespace

import pytest
from pydantic import ValidationError

from astrbot_plugin_yingying_core.activity_view import (
    read_activity,
    read_turn_diagnostics,
)
from astrbot_plugin_yingying_core.adapters.bilibili_video import VideoPage
from astrbot_plugin_yingying_core.audience_sharing import (
    abstract_cross_scope_mood,
    build_reading_coverage_summary,
    is_in_quiet_hours,
    normalize_share_url,
)
from astrbot_plugin_yingying_core.contracts import Actor, EvidenceRef, ScopeKey
from astrbot_plugin_yingying_core.mind import DesireProposal, MindSignal
from astrbot_plugin_yingying_core.platform_visit import MessageShareQueue
from astrbot_plugin_yingying_core.store import Repository, StoreError
from baseline_replay import (
    ReplayHarness,
    load_fixture,
    make_official_event,
)
from test_m2_plugin_memory import profile as m2_profile
from test_settings_view import setup_view


class FakeShareBilibili:
    uid = "3690998980937921"

    def __init__(self, *, transcript=None, duration=600.0):
        self.verify_count = 0
        self.page_calls = 0
        self.media_calls = []
        self.transcript = transcript
        self.duration = duration

    async def verify(self):
        self.verify_count += 1

    async def resolve_bvid(self, url):
        if "BV1uVH56jEFf" in url or "b23.tv/TNHPCnD" in url:
            return "BV1uVH56jEFf"
        return "BV1xx411c7mu"

    async def read_page(self, bvid):
        self.page_calls += 1
        return VideoPage(
            bvid=bvid,
            aid=1,
            cid=2,
            title="长视频实测",
            description="简介内容",
            author_uid=3,
            author_name="Up主测试",
            published_at=4,
            part_title="P1",
            duration=self.duration,
        )

    async def read_transcript(self, bvid, cid):
        return self.transcript

    async def read_media(self, page, *, options, decoder):
        self.media_calls.append((options["start"], options["end"]))
        return None

    async def frames(self, bvid, cid, options):
        return SimpleNamespace(
            status="observed",
            images=(
                SimpleNamespace(timestamp=options["start"], data=b"png-bytes"),
            ),
        )

    async def audio(self, bvid, cid, options):
        return SimpleNamespace(status="no_track", data=None, mime=None)


def _stub_share_media_observation(runtime):
    async def observe(request, *, item, options, admission_check=None):
        if admission_check:
            admission_check()
        return {
            "modalities": {
                "frames": {"status": "observed", "observation": "画面：黑底白字标题卡"}
            }
        }

    runtime.media.observe_media = observe


def _seed_work_version(
    runtime,
    *,
    scope: str,
    source_ev_id: str,
    task_id: str,
    work_id: str,
    version: int,
    title: str,
    progress: str,
    body: str,
    created_at: int | None = None,
) -> str:
    now = runtime.clock() if created_at is None else created_at
    result_body = json.dumps(
        {
            "type": "story_revision",
            "task_id": task_id,
            "observation": {
                "work_id": work_id,
                "version": version,
                "title": title,
                "progress": progress,
                "next_intent": "下一版构思",
            },
        },
        ensure_ascii=False,
        sort_keys=True,
        separators=(",", ":"),
    )
    with runtime.repository.transaction() as conn:
        if not conn.execute("SELECT 1 FROM yy_tasks WHERE id=?", (task_id,)).fetchone():
            conn.execute(
                "INSERT INTO yy_tasks(id,revision,created_at,updated_at,origin,origin_id,"
                "scope,goal,spec_json,spec_digest,state,priority,deadline_at) "
                "VALUES(?,1,?,?, 'desire',?,?, '创作作品','{\"executor\":\"story\"}','dig','succeeded',40,?)",
                (task_id, now, now, source_ev_id, scope, now),
            )
        result_ev_id = runtime.ingress.task_result(
            conn,
            task_id=task_id,
            event_id="story:" + task_id,
            body=result_body,
        )
        conn.execute(
            "INSERT INTO yy_work_versions(work_id,version,task_id,evidence_id,scope,"
            "created_at,title,body,progress,next_intent) VALUES(?,?,?,?,?,?,?,?,?,?)",
            (work_id, version, task_id, result_ev_id, scope, now, title, body, progress, "下一版构思"),
        )
    return result_ev_id


def _seed_shareable_web_result(runtime, *, scope, task_id, query, content):
    now = runtime.clock()
    body = json.dumps(
        {
            "type": "web_exploration",
            "task_id": task_id,
            "observation": {
                "status": "ok",
                "results": [
                    {
                        "url": f"https://example.com/lighting/{task_id}",
                        "title": query,
                        "read_at": now,
                        "range": "正文",
                        "content": content,
                    },
                ],
                "reflection": content,
            },
        },
        ensure_ascii=False,
    )
    with runtime.repository.transaction() as conn:
        conn.execute(
            "INSERT INTO yy_tasks(id,revision,created_at,updated_at,origin,origin_id,"
            "scope,goal,spec_json,spec_digest,state,priority,deadline_at) "
            "VALUES(?,1,?,?,'desire',?,?,?,'{\"executor\":\"web\"}','dig','succeeded',40,?)",
            (task_id, now, now, f"desire:{task_id}", scope, query, now),
        )
        evidence_id = runtime.ingress.task_result(
            conn, task_id=task_id, event_id=f"web:{task_id}", body=body
        )
        conn.execute(
            "INSERT INTO yy_task_candidates(task_id,evidence_id,state,social_state) "
            "VALUES(?,?,'candidate','pending')",
            (task_id, evidence_id),
        )
    return evidence_id


def test_audience_sharing_helpers_migration_046_and_settings_view(tmp_path):
    # URL normalization & deduplication
    u1 = normalize_share_url("https://www.bilibili.com/video/BV1uVH56jEFf/?spm_id_from=333.1007&vd_source=abc#reply1")
    u2 = normalize_share_url("HTTPS://m.bilibili.com/video/BV1uVH56jEFf?from_spmid=xx&utm_source=qq")
    assert u1 == "https://www.bilibili.com/video/BV1uVH56jEFf"
    assert u1 == u2

    # Mood abstraction contains zero personal details
    mood = abstract_cross_scope_mood("昨晚跟小王去雁门关夜游特别开心", fading=True)
    for secret in ("小王", "雁门关", "夜游", "昨晚"):
        assert secret not in mood
    assert "抽象语气提示" in mood and "余韵渐退" in mood

    # Coverage separation for long video without subtitle
    cov = build_reading_coverage_summary(
        duration=600,
        transcript=None,
        windows=[({"start": 0, "end": 20}, None, {}), ({"start": 190, "end": 210}, None, {}), ({"start": 390, "end": 410}, None, {})],
    )
    assert cov["verified_subtitles"] == {"available": False}
    assert cov["observed_segments"] == [[0.0, 20.0], [190.0, 210.0], [390.0, 410.0]]
    assert cov["uncovered_ranges"] == [[20.0, 190.0], [210.0, 390.0], [410.0, 600.0]]
    assert "无可用字幕轨" in cov["note_suffix"] and "20-190s" in cov["note_suffix"]

    # Quiet hours UTC+8 check
    dt_23 = int(datetime.fromisoformat("2026-11-24T23:30:00+08:00").timestamp() * 1000)
    dt_07 = int(datetime.fromisoformat("2026-11-24T07:30:00+08:00").timestamp() * 1000)
    dt_14 = int(datetime.fromisoformat("2026-11-24T14:30:00+08:00").timestamp() * 1000)
    assert is_in_quiet_hours(dt_23, 23, 8) is True
    assert is_in_quiet_hours(dt_07, 23, 8) is True
    assert is_in_quiet_hours(dt_14, 23, 8) is False

    # Profile validation
    with pytest.raises(ValidationError, match="AUTONOMOUS_SHARING_QQ_ONLY"):
        m2_profile(tmp_path, version="mvp0-plugin-m3-v1", audience_isolation_enabled=True)
    with pytest.raises(ValidationError, match="LINK_PREREAD_SCOPES_INVALID"):
        m2_profile(tmp_path, version="mvp0-plugin-qq-v1", link_preread_allowed_scopes=("",))
    with pytest.raises(ValidationError, match="AUTONOMOUS_SHARE_SCOPES_INVALID"):
        m2_profile(tmp_path, version="mvp0-plugin-qq-v1", autonomous_share_allowed_scopes=("g1", "g1"))

    # Migration 045 -> 046
    migrations_dir = Path(__file__).resolve().parent.parent / "migrations"
    all_sql = sorted(migrations_dir.glob("*.sql"))
    assert len(all_sql) == 70
    pre_046 = tmp_path / "pre_046"
    pre_046.mkdir()
    for f in all_sql[:45]:
        (pre_046 / f.name).write_text(f.read_text(encoding="utf-8"), encoding="utf-8")

    repo = Repository(tmp_path / "upgrade46.db")
    try:
        repo.migrate(now_ms=1000, directory=pre_046)
        before_tables = {
            r[0]
            for r in repo.connection.execute(
                "SELECT name FROM sqlite_master WHERE type='table'"
            ).fetchall()
        }
        assert "yy_work_publications" not in before_tables
        assert "yy_share_followups" not in before_tables

        repo.migrate(now_ms=2000, directory=migrations_dir)
        after_tables = {
            r[0]
            for r in repo.connection.execute(
                "SELECT name FROM sqlite_master WHERE type='table'"
            ).fetchall()
        }
        assert {
            "yy_work_publications",
            "yy_speech_work_dependencies",
            "yy_share_followups",
        } <= after_tables
        assert repo.connection.execute("PRAGMA integrity_check").fetchone()[0] == "ok"
        assert repo.connection.execute("PRAGMA foreign_key_check").fetchall() == []
    finally:
        repo.close()

    # SettingsView old profile load & Batch 5 save/status
    profile_path = tmp_path / "profile.json"
    old_doc = json.loads(m2_profile(tmp_path, version="mvp0-plugin-qq-v1").model_dump_json())
    for k in (
        "audience_isolation_enabled",
        "link_preread_enabled",
        "link_preread_allowed_scopes",
        "link_preread_daily_limit",
        "autonomous_share_mode",
        "autonomous_share_allowed_scopes",
        "share_quiet_hours_start",
        "share_quiet_hours_end",
        "share_followup_window_ms",
    ):
        old_doc.pop(k, None)
    profile_path.write_text(json.dumps(old_doc), encoding="utf-8")

    _, load, save = setup_view(profile_path, enabled=True)
    snap = load()
    assert snap["autonomous_sharing_status"]["saved"]["audience_isolation_enabled"] is False
    assert snap["autonomous_sharing_status"]["saved"]["autonomous_share_mode"] == "legacy"
    assert set(snap["autonomous_sharing_schema"]) == {
        "audience_isolation_enabled",
        "link_preread_enabled",
        "link_preread_allowed_scopes",
        "link_preread_daily_limit",
        "autonomous_share_mode",
        "autonomous_share_allowed_scopes",
        "share_quiet_hours_start",
        "share_quiet_hours_end",
        "share_followup_window_ms",
    }
    res = save(
        {
            "revision": snap["revision"],
            "audience_isolation_enabled": True,
            "link_preread_enabled": True,
            "link_preread_allowed_scopes": ["official/app-123/group/group-456"],
            "autonomous_share_mode": "gated",
            "autonomous_share_allowed_scopes": ["napcat/bot-2/group/group-456"],
        }
    )
    assert res["status"] == "success"
    snap2 = load()
    assert snap2["autonomous_sharing_status"]["saved"]["audience_isolation_enabled"] is True
    assert snap2["autonomous_sharing_status"]["saved"]["autonomous_share_mode"] == "gated"


def test_static_risk_2_fix_private_draft_and_reflections_to_group_and_publication_revoke(
    tmp_path,
):
    async def run():
        fixture = load_fixture()
        harness = ReplayHarness(tmp_path / "risk2_fixed", fixture)
        try:
            runtime, plugin = await harness.start(
                m4_groups=("group-456",),
                memory_enabled=True,
                unlimited=True,
                audience_isolation_enabled=True,
            )
            db = runtime.repository.connection
            priv_scope = "official/app-123/private/user-openid"
            grp_scope = "official/app-123/group/group-456"

            # 1. Seed private conversation -> maintenance -> private mood + view reflections + private draft work v1
            harness.http.push_text("记在私聊草稿本里啦。")
            await plugin.ingress_event(
                make_official_event(
                    "b5-priv-1",
                    harness.event_sends,
                    client=harness.official_client,
                    text="把孤城秘闻和我的私聊心情单独留好",
                    actor="user-openid",
                    private=True,
                    directed=True,
                    clock=harness.clock,
                )
            )
            await harness.drain()
            await runtime.send_next()

            priv_ev = db.execute(
                "SELECT id FROM yy_evidence WHERE scope=? AND external_id='b5-priv-1'",
                (priv_scope,),
            ).fetchone()
            _seed_work_version(
                runtime,
                scope=priv_scope,
                source_ev_id=priv_ev["id"],
                task_id="b5-priv-task",
                work_id="b5-work-secret",
                version=1,
                title="《私聊秘录》第一卷",
                progress="私聊草稿写到第3章雁门密道",
                body="私聊草稿正文：绝密接头暗号ALPHA-PRIVATE-01。",
            )

            harness.http.push_json(
                {
                    "claims": [],
                    "episodes": [],
                    "desire_candidates": [],
                    "reflections": [
                        {
                            "category": "mood",
                            "topic": "雁门",
                            "text": "私聊里和阿林聊完以后感到有点开心",
                            "support": [
                                {"evidence_id": priv_ev["id"], "quote": "单独留好"}
                            ],
                        },
                        {
                            "category": "view",
                            "topic": "孤城秘闻",
                            "text": "私聊具体看法：第三章的伏笔比群里讲的好得多",
                            "support": [
                                {"evidence_id": priv_ev["id"], "quote": "单独留好"}
                            ],
                        },
                    ],
                }
            )
            assert runtime.schedule_maintenance() is not None
            assert await runtime.run_maintenance_next()

            # Legacy / unpublished private work stays visible in its original private scope only
            assert len(runtime.life.works.visible_for_scope(scope=priv_scope)) == 1
            assert runtime.life.works.visible_for_scope(scope=grp_scope) == []
            harness.http.push_text("这是你在私聊记下的第一卷草稿。")
            await plugin.ingress_event(
                make_official_event(
                    "b5-priv-read-own",
                    harness.event_sends,
                    client=harness.official_client,
                    text="把《私聊秘录》的全文发我看看",
                    actor="user-openid",
                    private=True,
                    directed=True,
                    clock=harness.clock,
                )
            )
            await harness.drain()
            await runtime.send_next()
            req_priv_own = harness.http.requests[-1]
            assert "《私聊秘录》第一卷" in json.dumps(req_priv_own, ensure_ascii=False)
            assert "send_work_full_text" in [
                t["function"]["name"] for t in (req_priv_own.get("tools") or [])
            ]

            # 2. Negative check: group inquiry must NOT see private work title/progress/body, view, source scope, or _SEND_WORK_TOOL!
            harness.http.push_text("最近还没公开的新稿子可以发哦。")
            await plugin.ingress_event(
                make_official_event(
                    "b5-grp-neg",
                    harness.event_sends,
                    client=harness.official_client,
                    text="群里问孤城秘闻：最近有写什么新作品吗？能看看吗？",
                    actor="group-member-9",
                    group="group-456",
                    directed=True,
                    clock=harness.clock,
                )
            )
            await harness.drain()
            neg_send = await runtime.send_next()
            assert neg_send["state"] == "submitted"
            req_neg = harness.http.requests[-1]
            req_neg_dump = json.dumps(req_neg, ensure_ascii=False)
            assert "《私聊秘录》" not in req_neg_dump
            assert "雁门密道" not in req_neg_dump
            assert "ALPHA-PRIVATE-01" not in req_neg_dump
            assert "私聊具体看法" not in req_neg_dump
            assert f"来源场景：{priv_scope}" not in req_neg_dump
            assert "阿林" not in req_neg_dump
            assert "抽象语气提示" in req_neg_dump
            neg_tools = [t["function"]["name"] for t in (req_neg.get("tools") or [])]
            assert "send_work_full_text" not in neg_tools

            # 3. Publish v1 to group AND add unpublished v2 in private -> group sees ONLY v1!
            pub_info = runtime.life.works.publish(
                work_id="b5-work-secret", version=1, target_scope=grp_scope
            )
            assert pub_info["status"] == "published"

            harness.http.push_text("收到二稿草稿。")
            await plugin.ingress_event(
                make_official_event(
                    "b5-priv-2",
                    harness.event_sends,
                    client=harness.official_client,
                    text="继续写二稿内部版",
                    actor="user-openid",
                    private=True,
                    directed=True,
                    clock=harness.clock,
                )
            )
            await harness.drain()
            await runtime.send_next()
            priv_ev2 = db.execute(
                "SELECT id FROM yy_evidence WHERE scope=? AND external_id='b5-priv-2'",
                (priv_scope,),
            ).fetchone()
            _seed_work_version(
                runtime,
                scope=priv_scope,
                source_ev_id=priv_ev2["id"],
                task_id="b5-priv-task-v2",
                work_id="b5-work-secret",
                version=2,
                title="《私聊秘录》未公开二稿",
                progress="二稿内部绝密进度",
                body="二稿正文SECRET-V2-UNPUBLISHED。",
                created_at=harness.clock.now_ms() + 100,
            )

            harness.http.push_tool_call(
                call_id="call-pub-v1",
                name="send_work_full_text",
                arguments={"serial": 1},
            )
            harness.http.push_text("这是第一卷全文：")
            await plugin.ingress_event(
                make_official_event(
                    "b5-grp-pub-v1",
                    harness.event_sends,
                    client=harness.official_client,
                    text="把你公开的《私聊秘录》发一下全文",
                    actor="group-member-9",
                    group="group-456",
                    directed=True,
                    clock=harness.clock,
                )
            )
            await harness.drain()
            pub_req_dump = json.dumps(harness.http.requests[-2], ensure_ascii=False)
            assert "《私聊秘录》第一卷" in pub_req_dump
            assert "未公开二稿" not in pub_req_dump
            assert "SECRET-V2-UNPUBLISHED" not in pub_req_dump

            # 4. Revoke publication BEFORE send_next() -> queued speech immediately invalidated!
            rev_info = runtime.life.works.revoke_publication(
                work_id="b5-work-secret", version=1, target_scope=grp_scope
            )
            assert rev_info["status"] == "revoked"
            sends_before = len(harness.event_sends)
            assert await runtime.send_next() is None
            assert len(harness.event_sends) == sends_before
            assert (
                db.execute(
                    "SELECT s.state FROM yy_speeches s JOIN yy_jobs j ON j.scope=s.scope AND j.dedup_key=s.cause_id "
                    "JOIN yy_evidence e ON e.id=j.payload_ref WHERE e.external_id='b5-grp-pub-v1'"
                ).fetchone()[0]
                == "stale"
            )

            # Subsequent group ask sees NO work again
            harness.http.push_text("那版我先收回了，暂时看不了啦。")
            await plugin.ingress_event(
                make_official_event(
                    "b5-grp-after-revoke",
                    harness.event_sends,
                    client=harness.official_client,
                    text="再发一次刚才那篇？",
                    actor="group-member-9",
                    group="group-456",
                    directed=True,
                    clock=harness.clock,
                )
            )
            await harness.drain()
            await runtime.send_next()
            after_rev_req = harness.http.requests[-1]
            after_rev_dump = json.dumps(after_rev_req, ensure_ascii=False)
            assert "你在当前会话可提供的虚构作品" not in after_rev_dump
            assert "私聊草稿写到第3章雁门密道" not in after_rev_dump
            assert "ALPHA-PRIVATE-01" not in after_rev_dump
            assert runtime.life.works.visible_for_scope(scope=grp_scope) == []
            assert "send_work_full_text" not in [
                t["function"]["name"] for t in (after_rev_req.get("tools") or [])
            ]
        finally:
            await harness.close()

    asyncio.run(run())


def test_link_preread_dedup_consent_budget_coverage_and_revocation(tmp_path):
    async def run():
        fixture = load_fixture()
        harness = ReplayHarness(tmp_path / "preread", fixture)
        try:
            grp_ok = "official/app-123/group/group-456"
            grp_denied = "official/app-123/group/group-789"
            runtime, plugin = await harness.start(
                unlimited=True,
                memory_enabled=True,
                link_preread_enabled=True,
                link_preread_allowed_scopes=(grp_ok,),
                link_preread_daily_limit=2,
            )
            fake_bili = FakeShareBilibili(transcript=None, duration=600.0)
            runtime.share_visits = MessageShareQueue(runtime, fake_bili)
            _stub_share_media_observation(runtime)
            db = runtime.repository.connection

            def choose(scope, external_id):
                message = db.execute(
                    "SELECT * FROM yy_evidence WHERE scope=? AND external_id=?",
                    (scope, external_id),
                ).fetchone()
                return runtime.share_visits.request_observation(message, "")[0]

            # An explicit selection still respects scope consent.
            harness.http.push_text("收到分享。")
            await plugin.ingress_event(
                make_official_event(
                    "pr-deny-1",
                    harness.event_sends,
                    client=harness.official_client,
                    group="group-789",
                    text="看这个 https://www.bilibili.com/video/BV1uVH56jEFf?spm_id_from=a",
                    directed=True,
                    clock=harness.clock,
                )
            )
            await harness.drain()
            await runtime.send_next()
            assert (
                db.execute(
                    "SELECT COUNT(*) FROM yy_jobs WHERE kind='bilibili_share_visit'"
                ).fetchone()[0]
                == 0
            )
            assert choose(grp_denied, "pr-deny-1")["reason"] == "PREREAD_SCOPE_NOT_ALLOWED"
            assert db.execute(
                "SELECT 1 FROM yy_audit WHERE reason_code='PREREAD_SCOPE_NOT_ALLOWED'"
            ).fetchone()

            # 2. Duplicate normalized links in consented scope create only ONE task
            harness.http.push_text("我先看看。")
            await plugin.ingress_event(
                make_official_event(
                    "pr-ok-1",
                    harness.event_sends,
                    client=harness.official_client,
                    group="group-456",
                    text="看这个 https://www.bilibili.com/video/BV1uVH56jEFf/?spm_id_from=333.1007",
                    directed=True,
                    clock=harness.clock,
                )
            )
            harness.http.push_text("还是同一个视频呢。")
            await plugin.ingress_event(
                make_official_event(
                    "pr-ok-2",
                    harness.event_sends,
                    client=harness.official_client,
                    group="group-456",
                    text="再发一遍 https://m.bilibili.com/video/BV1uVH56jEFf?vd_source=xyz#reply",
                    directed=True,
                    clock=harness.clock,
                )
            )
            await harness.drain()
            while await runtime.send_next():
                pass
            first = choose(grp_ok, "pr-ok-1")
            second = choose(grp_ok, "pr-ok-2")
            assert first["status"] == second["status"] == "pending"
            assert first["task_id"] == second["task_id"]
            assert (
                db.execute(
                    "SELECT COUNT(*) FROM yy_jobs WHERE kind='bilibili_share_visit'"
                ).fetchone()[0]
                == 1
            )

            # Check actual sampled coverage and the missing subtitle track.
            assert await runtime.share_visits.run_next() is True
            assert len(fake_bili.media_calls) >= 2
            while await runtime.send_next():
                pass
            proj_note = db.execute(
                "SELECT text FROM yy_projections WHERE subject_id='yingying:reflection' ORDER BY updated_at DESC LIMIT 1"
            ).fetchone()[0]
            assert "可验证字幕：无可用字幕轨" in proj_note
            assert "未观察画面区间：" in proj_note

            # 3. Second distinct link hits budget limit=2; third link exceeds limit!
            for idx, bvid in enumerate(("BV1ab411c7mA", "BV1cd411c7mB"), 2):
                harness.http.push_text("收到链接。")
                await plugin.ingress_event(
                    make_official_event(
                        f"pr-link-{idx}",
                        harness.event_sends,
                        client=harness.official_client,
                        group="group-456",
                        text=f"再看个 https://www.bilibili.com/video/{bvid}",
                        directed=True,
                        clock=harness.clock,
                    )
                )
            await harness.drain()
            while await runtime.send_next():
                pass
            assert choose(grp_ok, "pr-link-2")["status"] == "pending"
            assert choose(grp_ok, "pr-link-3")["reason"] == "PREREAD_BUDGET_EXCEEDED"
            assert (
                db.execute(
                    "SELECT COUNT(*) FROM yy_jobs WHERE kind='bilibili_share_visit'"
                ).fetchone()[0]
                == 2
            )
            assert db.execute(
                "SELECT 1 FROM yy_audit WHERE reason_code='PREREAD_BUDGET_EXCEEDED'"
            ).fetchone()

            # 4. Revoking consent cancels pending job safely with PREREAD_SCOPE_REVOKED
            runtime.release_profile = runtime.release_profile.model_copy(
                update={"link_preread_allowed_scopes": ()}
            )
            assert await runtime.share_visits.run_next() is True
            revoked_job = db.execute(
                "SELECT state, reason_code FROM yy_jobs WHERE kind='bilibili_share_visit' AND reason_code='PREREAD_SCOPE_REVOKED'"
            ).fetchone()
            assert tuple(revoked_job) == ("failed", "PREREAD_SCOPE_REVOKED")

            # Prior saved projection observation remains readable under original scope/reflection
            assert db.execute(
                "SELECT COUNT(*) FROM yy_projections WHERE status='active' AND subject_id='yingying:reflection'"
            ).fetchone()[0] >= 1
        finally:
            await harness.close()

    asyncio.run(run())


def test_autonomous_share_quiet_hours_waiting_followup_closure_and_restart(tmp_path):
    async def run():
        fixture = load_fixture()
        harness = ReplayHarness(tmp_path / "share_cycle", fixture)
        harness2 = None
        try:
            group_scope = "official/app-123/group/group-456"
            priv_scope = "official/app-123/private/user-openid"
            start_kwargs = dict(
                m4_groups=("group-456",),
                memory_enabled=True,
                unlimited=True,
                audience_isolation_enabled=True,
                autonomous_share_mode="gated",
                autonomous_share_allowed_scopes=(group_scope,),
                share_quiet_hours_start=23,
                share_quiet_hours_end=8,
                share_followup_window_ms=120_000,
            )
            runtime, plugin = await harness.start(**start_kwargs)
            db = runtime.repository.connection

            async def group_message(replay, active_plugin, external_id, text):
                await active_plugin.ingress_event(
                    make_official_event(
                        external_id,
                        replay.event_sends,
                        client=replay.official_client,
                        text=text,
                        clock=replay.clock,
                    )
                )

            async def share(replay, active_runtime, *, result_id, text):
                connection = active_runtime.repository.connection
                assert active_runtime.social.schedule() is True
                job = connection.execute(
                    "SELECT j.*,e.scope AS source_scope FROM yy_jobs j JOIN yy_evidence e ON e.id=j.payload_ref "
                    "WHERE j.dedup_key LIKE 'social-result:%' AND j.state='pending'"
                ).fetchone()
                assert job["kind"] == "proactive"
                assert job["scope"] == job["source_scope"] == group_scope
                assert active_runtime.social.candidate(job["id"])["id"] == result_id
                replay.http.push_json({"speak": True, "text": text, "share_action": "share"})
                assert await active_runtime.run_next()
                assert connection.execute(
                    "SELECT 1 FROM yy_share_followups WHERE source_evidence_id=? AND state='awaiting_reply'",
                    (result_id,),
                ).fetchone() is None
                sent = await active_runtime.send_next()
                assert sent["state"] == "submitted"
                assert replay.context_sends[-1]["chain"] == text
                assert connection.execute(
                    "SELECT mode,state,reason_code FROM yy_share_followups WHERE speech_id=?",
                    (sent["id"],),
                ).fetchone()[:] == ("attach", "awaiting_reply", "SHARE_SENT")
                await replay.drain()
                return sent

            # Establish a private work v1 + candidate in private scope
            harness.http.push_text("私聊记下了。")
            await plugin.ingress_event(
                make_official_event(
                    "priv-seed-1",
                    harness.event_sends,
                    client=harness.official_client,
                    actor="user-openid",
                    private=True,
                    text="最近写了个守灯人故事",
                    directed=True,
                    clock=harness.clock,
                )
            )
            await harness.drain()
            await runtime.send_next()
            priv_ev = db.execute(
                "SELECT id FROM yy_evidence WHERE scope=? AND external_id='priv-seed-1'",
                (priv_scope,),
            ).fetchone()
            result_ev_id = _seed_work_version(
                runtime,
                scope=priv_scope,
                source_ev_id=priv_ev["id"],
                task_id="share-work-task",
                work_id="share-work-1",
                version=1,
                title="《守灯笔记》",
                progress="写完开篇",
                body="公开候选正文第一版。",
            )
            with runtime.repository.transaction() as conn:
                conn.execute(
                    "INSERT INTO yy_task_candidates(task_id,evidence_id,state,social_state) VALUES(?,?,'candidate','pending')",
                    ("share-work-task", result_ev_id),
                )

            ts_14 = int(datetime.fromisoformat("2026-11-25T14:00:00+08:00").timestamp() * 1000)
            harness.clock.advance(ts_14 - harness.clock.now_ms(), runtime)

            async def answer_group(
                replay, active_runtime, active_plugin, external_id, text="等一下先别走"
            ):
                replay.http.push_text("好，我在这边听着呢。")
                await group_message(replay, active_plugin, external_id, text)
                await replay.drain()
                assert (await active_runtime.send_next())["state"] == "submitted"
                await replay.drain()

            await answer_group(harness, runtime, plugin, "group-open")
            assert runtime.release_profile.allows_proactive(group_scope)
            assert runtime.social.schedule() is False
            runtime.life.works.publish(work_id="share-work-1", version=1, target_scope=group_scope)
            assert len(runtime.life.works.visible_for_scope(scope=group_scope)) == 1
            assert runtime.social.schedule() is False

            share_ev_id = _seed_shareable_web_result(
                runtime,
                scope=group_scope,
                task_id="share-web-task",
                query="路灯的遮光罩",
                content="遮光罩能减少射向窗户的光。",
            )
            ts_23 = int(datetime.fromisoformat("2026-11-25T23:30:00+08:00").timestamp() * 1000)
            harness.clock.advance(ts_23 - harness.clock.now_ms(), runtime)
            await answer_group(harness, runtime, plugin, "group-quiet")
            assert db.execute(
                "SELECT r.deadline FROM yy_m3x_routes r JOIN yy_evidence e ON e.id=r.evidence_id "
                "WHERE e.external_id='group-quiet'"
            ).fetchone()["deadline"] > harness.clock.now_ms()
            assert runtime.social.schedule() is False

            ts_14 = int(datetime.fromisoformat("2026-11-26T14:00:00+08:00").timestamp() * 1000)
            harness.clock.advance(ts_14 - harness.clock.now_ms(), runtime)
            await group_message(harness, plugin, "group-waiting", "等一下先别走")
            assert runtime.social.schedule() is False
            harness.http.push_text("好，我在这边听着呢。")
            await harness.drain()
            assert runtime.social.schedule() is False
            assert (await runtime.send_next())["state"] == "submitted"
            await harness.drain()
            allowed = runtime.release_profile
            runtime.release_profile = allowed.model_copy(update={"autonomous_share_allowed_scopes": ()})
            assert runtime.social.schedule() is False
            assert len(runtime.life.works.visible_for_scope(scope=group_scope)) == 1
            runtime.release_profile = allowed
            send_share = await share(
                harness,
                runtime,
                result_id=share_ev_id,
                text="查到路灯的遮光罩能减少照进窗户的光。你们附近的路灯有装这种罩子吗？",
            )

            # 4. Unanswered followup window expires -> closed_no_followup & candidate retained
            harness.clock.advance(130_000, runtime)
            assert runtime.social.schedule() is False
            fup_closed = db.execute(
                "SELECT state, reason_code FROM yy_share_followups WHERE speech_id=?",
                (send_share["id"],),
            ).fetchone()
            assert tuple(fup_closed) == ("closed_no_followup", "SHARE_NO_FOLLOWUP_CLOSED")
            assert (
                db.execute(
                    "SELECT social_state FROM yy_task_candidates WHERE task_id='share-web-task'"
                ).fetchone()[0]
                == "retained"
            )

            # A late reply leaves the first followup closed.
            await answer_group(harness, runtime, plugin, "group-late-reply")
            assert (
                db.execute(
                    "SELECT state FROM yy_share_followups WHERE speech_id=?",
                    (send_share["id"],),
                ).fetchone()[0]
                == "closed_no_followup"
            )

            saved_now = harness.clock.now_ms()
            await harness.close()
            harness2 = ReplayHarness(harness.workdir, fixture)
            harness2.clock.advance(max(1000, saved_now + 1_260_000 - harness2.clock.now_ms()))
            runtime2, plugin2 = await harness2.start(**start_kwargs)
            db2 = runtime2.repository.connection
            await answer_group(harness2, runtime2, plugin2, "group-reopened")
            assert runtime2.social.schedule() is False
            assert db2.execute(
                "SELECT COUNT(*) FROM yy_jobs WHERE kind='proactive' AND dedup_key LIKE 'social-result:%'"
            ).fetchone()[0] == 1
            assert db2.execute(
                "SELECT COUNT(*) FROM yy_jobs WHERE kind='social_share'"
            ).fetchone()[0] == 0

            # A second manual publication remains visible after restart.
            harness2.http.push_text("记下第二篇新稿。")
            await plugin2.ingress_event(
                make_official_event(
                    "priv-seed-2",
                    harness2.event_sends,
                    client=harness2.official_client,
                    actor="user-openid",
                    private=True,
                    text="写第二篇番外灵感",
                    directed=True,
                    clock=harness2.clock,
                )
            )
            await harness2.drain()
            await runtime2.send_next()
            priv_ev2 = db2.execute(
                "SELECT id FROM yy_evidence WHERE scope=? AND external_id='priv-seed-2'",
                (priv_scope,),
            ).fetchone()
            result_ev_id2 = _seed_work_version(
                runtime2,
                scope=priv_scope,
                source_ev_id=priv_ev2["id"],
                task_id="share-work-task-2",
                work_id="share-work-2",
                version=1,
                title="《守灯番外》",
                progress="番外完成",
                body="第二篇公开正文。",
            )
            with runtime2.repository.transaction() as conn:
                conn.execute(
                    "INSERT INTO yy_task_candidates(task_id,evidence_id,state,social_state) VALUES(?,?,'candidate','pending')",
                    ("share-work-task-2", result_ev_id2),
                )
            runtime2.life.works.publish(work_id="share-work-2", version=1, target_scope=group_scope)
            assert runtime2.social.schedule() is False

            # A timely reply engages a new share after restart.
            share_ev_id2 = _seed_shareable_web_result(
                runtime2,
                scope=group_scope,
                task_id="share-web-task-2",
                query="路灯色温",
                content="低色温的灯光看起来更暖。",
            )
            await harness2.drain()
            send_share2 = await share(
                harness2,
                runtime2,
                result_id=share_ev_id2,
                text="查到色温越低，路灯看起来越暖。你们喜欢偏暖的灯光吗？",
            )
            await answer_group(
                harness2, runtime2, plugin2, "group-timely-reply", "我更喜欢暖色，照在树叶上很好看。"
            )
            fup2 = db2.execute(
                "SELECT state, reason_code FROM yy_share_followups WHERE speech_id=?",
                (send_share2["id"],),
            ).fetchone()
            assert tuple(fup2) == ("engaged", "SHARE_ENGAGED")

            # 8. ActivityView read-only check & non-mutation of turn_summary
            changes_before = db2.total_changes
            act = read_activity(runtime2)
            diag = read_turn_diagnostics(runtime2, limit=None)
            assert db2.total_changes == changes_before
            assert act["turn_summary"] == diag["summary"]
            assert act["autonomous_sharing"]["audience_isolation_enabled"] is True
            assert act["autonomous_sharing"]["followup_counts"]["closed_no_followup"] == 1
            assert act["autonomous_sharing"]["followup_counts"]["engaged"] == 1
            assert len(act["autonomous_sharing"]["publications"]) == 2

            _seed_shareable_web_result(
                runtime2,
                scope=group_scope,
                task_id="share-web-off",
                query="街灯时间",
                content="夜晚照明时间因季节而异。",
            )
            await harness2.drain()
            runtime2.release_profile = runtime2.release_profile.model_copy(
                update={"autonomous_share_mode": "off"}
            )
            assert runtime2.social.schedule() is False
            assert len(runtime2.life.works.visible_for_scope(scope=group_scope)) == 2
        finally:
            await harness.close()
            if harness2 is not None:
                await harness2.close()

    asyncio.run(run())
