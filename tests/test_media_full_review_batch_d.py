"""Offline & real-FFmpeg regression tests for Batch D: hierarchical synthesis, Q&A, secondary inspection, notifications, QQ tool, share trigger, interest action, and Activity View."""

import asyncio
import json
import shutil
import subprocess
from pathlib import Path
from types import SimpleNamespace

from astrbot_plugin_yingying_core.activity_view import read_activity
from astrbot_plugin_yingying_core.contracts import Actor, EvidenceRef
from astrbot_plugin_yingying_core.media_review_synthesis import CHAPTER_SEGMENT_SIZE
from astrbot_plugin_yingying_core.mind import DesireProposal, MindSignal
from astrbot_plugin_yingying_core.person import AccountKey
from astrbot_plugin_yingying_core.platform_visit import MessageShareQueue
from astrbot_plugin_yingying_core.store import StoreError
from astrbot_plugin_yingying_core.temporal_media import TemporalInput
from test_autonomous_interest_stage_a import _seed_evidence
from test_bilibili_share import (
    FakeBilibili,
    _stub_media_observation,
)
from test_f1_accounts import onebot
from test_f2_memory_tool import scripted_http
from test_images_m1 import assistant, setup
from test_m3x_qq_native import drain
from test_temporal_media_m2 import clips as m2_clips, component

clips = m2_clips


def _make_dir(base: Path, name: str) -> Path:
    d = base / name
    d.mkdir(parents=True, exist_ok=True)
    return d


def _make_av_clip(ffmpeg_path: str, out_path: Path, *, duration_s: int) -> bytes:
    subprocess.run(
        [
            ffmpeg_path,
            "-v",
            "error",
            "-y",
            "-f",
            "lavfi",
            "-i",
            f"color=red:s=64x48:r=8:d={duration_s}",
            "-f",
            "lavfi",
            "-i",
            f"sine=frequency=660:duration={duration_s}",
            "-c:v",
            "mpeg4",
            "-c:a",
            "pcm_s16le",
            str(out_path),
        ],
        capture_output=True,
        check=True,
    )
    return out_path.read_bytes()


def _make_audio_wav(ffmpeg_path: str, out_path: Path, *, duration_s: int) -> bytes:
    subprocess.run(
        [
            ffmpeg_path,
            "-v",
            "error",
            "-y",
            "-f",
            "lavfi",
            "-i",
            f"sine=frequency=520:duration={duration_s}",
            "-c:a",
            "pcm_s16le",
            str(out_path),
        ],
        capture_output=True,
        check=True,
    )
    return out_path.read_bytes()


def _tool_call(call_id: str, name: str, arguments: dict) -> dict:
    return {
        "role": "assistant",
        "content": "",
        "tool_calls": [
            {
                "id": call_id,
                "type": "function",
                "function": {
                    "name": name,
                    "arguments": json.dumps(arguments, ensure_ascii=False),
                },
            }
        ],
    }


def test_batch_d_three_part_causal_chain_ending_twist_synthesis_qa_and_reinspect(
    tmp_path, monkeypatch, clips
):
    assert CHAPTER_SEGMENT_SIZE == 6

    async def run():
        db_dir = _make_dir(tmp_path, "synth_chain")
        rt, pl = await setup(
            db_dir,
            monkeypatch,
            profile_extra={
                **clips.profile,
                "media_full_review_enabled": True,
                "max_http_attempts": 100,
            },
        )
        scope = rt.release_profile.owned_scope
        try:
            clip_bytes = _make_av_clip(
                clips.profile["ffmpeg_path"], db_dir / "fourteen.mkv", duration_s=14
            )
            ev = _seed_evidence(rt, evidence_id="ev-d-chain", scope=scope, text="14秒长片")
            review = rt.media_reviews.submit_review(
                scope=scope,
                account_id="official/app-123",
                source_evidence_id=ev["id"],
                media_platform="bilibili",
                media_key="BV1uVH56jEFf#cid:301",
                request_text="看完整条视频，理清首中尾因果和片尾反转",
                duration_ms=14_000,
                window_ms=2_000,
            )
            assert review["total_segments"] == 7  # > 6 triggers 2 chapters + 1 overall tier!

            def resolver(_rev, seg):
                idx = int(seg["segment_index"])
                return TemporalInput(
                    position=idx,
                    origin={"kind": "local", "media_type": "video"},
                    original=clip_bytes,
                    id=f"chain-{idx}",
                )

            http_replies = []
            for idx in range(7):
                if idx == 0:
                    http_replies.extend(
                        [
                            assistant("开头第0段：红衣角色在桥头交出一把旧铜钥匙"),
                            assistant("台词：保管好这把钥匙，不到最后别打开"),
                            assistant("声音：急促脚步声与低沉风声"),
                        ]
                    )
                elif idx == 3:
                    http_replies.extend(
                        [
                            assistant("中段第3段：角色发现铁门锁孔与铜钥匙吻合但迟疑停手"),
                            assistant("台词：等等，门后好像有另一道声音"),
                            assistant("声音：金属碰撞声后音乐骤停转为紧张弦乐"),
                        ]
                    )
                elif idx == 6:
                    http_replies.extend(
                        [
                            assistant("结尾第6段：角色回头看向桥头，揭晓铜钥匙其实打开的是他自己的日记盒"),
                            assistant("台词：原来寄出钥匙的人就是十年前的我"),
                            assistant("声音：弦乐收束为轻柔钢琴尾奏"),
                        ]
                    )
                else:
                    http_replies.extend(
                        [
                            assistant(f"第{idx}段过渡走廊画面"),
                            assistant(f"第{idx}段无关键对白"),
                            assistant(f"第{idx}段平稳环境声"),
                        ]
                    )

            # Hierarchical synthesis: Chapter 0 (seg 0..5), Chapter 1 (seg 6), Overall synthesis
            http_replies.extend(
                [
                    assistant(
                        json.dumps(
                            {
                                "title": "起承阶段",
                                "summary": "开头 bridge 交接铜钥匙，中段铁门前声画突变让人迟疑",
                                "causal_links": ["开头取得铜钥匙导致中段在铁门前犹豫"],
                                "uncertainties": [],
                            },
                            ensure_ascii=False,
                        )
                    ),
                    assistant(
                        json.dumps(
                            {
                                "title": "终局揭晓",
                                "summary": "片尾回头呼应桥头交接，钥匙其实打开自己的日记盒",
                                "causal_links": ["结尾呼应开头交接桥段"],
                                "uncertainties": [],
                            },
                            ensure_ascii=False,
                        )
                    ),
                    assistant(
                        json.dumps(
                            {
                                "overall_summary": "从桥头交接铜钥匙起，经中段铁门声画骤停迟疑，至片尾回头揭示寄件人是十年前的自己。",
                                "events": [
                                    {
                                        "segment_index": 0,
                                        "range_ms": [0, 2000],
                                        "modalities": ["visual", "dialogue", "sound"],
                                        "summary": "桥头交接铜钥匙并叮嘱不到最后别打开",
                                    },
                                    {
                                        "segment_index": 3,
                                        "range_ms": [6000, 8000],
                                        "modalities": ["visual", "dialogue", "sound"],
                                        "summary": "铁门前音乐骤停、听见门后声响而迟疑",
                                    },
                                    {
                                        "segment_index": 6,
                                        "range_ms": [12000, 14000],
                                        "modalities": ["visual", "dialogue", "sound"],
                                        "summary": "片尾回头反转：钥匙打开十年前自己的日记盒",
                                    },
                                ],
                                "causal_links": [
                                    "第0段交接铜钥匙 -> 第3段铁门停顿 -> 第6段片尾回头呼应桥头揭晓寄件人身份"
                                ],
                                "ending_twist": "结尾回头揭示寄出铜钥匙的正是十年前的自己，开的是个人日记盒。",
                                "uncertainties": [],
                            },
                            ensure_ascii=False,
                        )
                    ),
                ]
            )

            calls = scripted_http(monkeypatch, http_replies)
            for _ in range(7):
                assert await rt.media_reviews.run_next(segment_source_resolver=resolver) is True
            assert len(calls) == 24  # 7 * 3 segments + 2 chapters + 1 overall synthesis

            done = rt.media_reviews.get_review(review["id"], scope=scope)
            assert done["status"] == "complete"
            assert done["observed_segments"] == 7
            assert "按分段看完了" in done["status_text"]
            assert len(done["synthesis"]["chapters"]) == 2
            assert "日记盒" in done["synthesis"]["ending_twist"]
            assert done["coverage"]["status"] == "complete"

            qa = await rt.media_reviews.query_review(
                review["id"],
                scope=scope,
                question="片尾反转跟开头交接钥匙和中间声音变化有什么关系？",
            )
            cited_indices = {c["segment_index"] for c in qa["citations"]}
            assert 6 in cited_indices
            assert any(c["range_ms"] == [12000, 14000] for c in qa["citations"])
            assert "日记盒" in qa["ending_twist"]

            # Targeted secondary re-inspection with crop & denser frames; baseline coverage must stay unchanged
            def reinspect_reply(payload):
                prompt = payload["messages"][-1]["content"][0]["text"]
                if "只提取裁剪区域内" in prompt:
                    return assistant("硬字幕：2016年秋日记录")
                if payload["model"] == "asr-fixture":
                    return assistant("复核对白：门后低语")
                if payload["model"] == "audio-fixture":
                    return assistant("复核声音：弦乐骤停的瞬态呼吸声")
                return assistant("加密抽帧看到铁门左下角刻字日期")

            calls_re = scripted_http(monkeypatch, reinspect_reply)
            re_qa = await rt.media_reviews.query_review(
                review["id"],
                scope=scope,
                question="放大看看第4秒到第6秒底部硬字幕写着什么",
                range_ms=(4000, 6000),
                reinspect=True,
                frame_count=4,
                crop=(100, 800, 900, 980),
                segment_source_resolver=resolver,
            )
            assert len(calls_re) == 4
            assert re_qa["reinspection"]["segment_index"] == 2
            assert re_qa["reinspection"]["hard_subtitles"]["status"] == "observed"
            assert "2016年秋日" in re_qa["reinspection"]["hard_subtitles"]["text"]
            after_re = rt.media_reviews.get_review(review["id"], scope=scope)
            assert after_re["observed_segments"] == 7
            assert after_re["total_segments"] == 7
            assert after_re["coverage"] == done["coverage"]
        finally:
            await pl.terminate()

    asyncio.run(run())


def test_batch_d_audio_only_complete_partial_cancelled_wording_and_single_notification(
    tmp_path, monkeypatch, clips
):
    async def run():
        db_dir = _make_dir(tmp_path, "audio_notify")
        rt, pl = await setup(
            db_dir,
            monkeypatch,
            profile_extra={
                **clips.profile,
                "media_full_review_enabled": True,
                "max_http_attempts": 100,
            },
        )
        scope = rt.release_profile.owned_scope
        try:
            wav_bytes = _make_audio_wav(
                clips.profile["ffmpeg_path"], db_dir / "voice_note.wav", duration_s=4
            )
            ev = _seed_evidence(rt, evidence_id="ev-d-aud", scope=scope, text="4秒纯音频备忘")
            rev = rt.media_reviews.submit_review(
                scope=scope,
                account_id="official/app-123",
                source_evidence_id=ev["id"],
                media_platform="qq",
                media_key="qq-audio-1",
                request_text="听完这段录音告诉我重点",
                duration_ms=4_000,
                window_ms=2_000,
                notify_on_complete=True,
            )

            def wav_resolver(_rev, seg):
                return TemporalInput(
                    position=int(seg["segment_index"]),
                    origin={"kind": "local", "media_type": "audio"},
                    original=wav_bytes,
                    id=f"aud-{seg['segment_index']}",
                )

            calls = scripted_http(
                monkeypatch,
                [
                    assistant("前半段台词：明天下午两点开会"),
                    assistant("前半段语气平稳无背景音乐"),
                    assistant("后半段台词：别忘了带实验样品"),
                    assistant("后半段有翻纸沙沙声"),
                    assistant(
                        json.dumps(
                            {
                                "overall_summary": "通知明天下午两点开会并嘱咐带实验样品，无背景音乐。",
                                "events": [
                                    {"segment_index": 0, "range_ms": [0, 2000], "summary": "定于明午两点开会"},
                                    {"segment_index": 1, "range_ms": [2000, 4000], "summary": "提醒带实验样品"},
                                ],
                                "causal_links": [],
                                "ending_twist": "",
                                "uncertainties": [],
                            },
                            ensure_ascii=False,
                        )
                    ),
                ],
            )
            assert await rt.media_reviews.run_next(segment_source_resolver=wav_resolver) is True
            assert await rt.media_reviews.run_next(segment_source_resolver=wav_resolver) is True
            assert len(calls) == 5  # 2 segments * (ASR + audio) + 1 overall synthesis (no vision)

            done = rt.media_reviews.get_review(rev["id"], scope=scope)
            assert done["status"] == "complete"
            assert done["coverage"]["tracks"]["video"]["status"] == "not_applicable"
            assert "听完了" in done["status_text"] and "看完了" not in done["status_text"]
            assert done["notified_speech_id"] is not None

            db = rt.repository.connection
            speeches = db.execute(
                "SELECT id,state FROM yy_speeches WHERE cause_id=?",
                (f"media-review-notify:{rev['id']}",),
            ).fetchall()
            assert len(speeches) == 1

            # Retries / recover / duplicate notification calls MUST NOT emit a second notification
            rt.media_reviews._maybe_notify_review_complete(rev["id"])
            rt.media_reviews.recover()
            assert (
                db.execute(
                    "SELECT COUNT(*) FROM yy_speeches WHERE cause_id=?",
                    (f"media-review-notify:{rev['id']}",),
                ).fetchone()[0]
                == 1
            )

            # Partial synthesis-failure review must NOT claim completion
            ev_p = _seed_evidence(rt, evidence_id="ev-d-part", scope=scope, text="局部录音")
            rev_p = rt.media_reviews.submit_review(
                scope=scope,
                account_id="official/app-123",
                source_evidence_id=ev_p["id"],
                media_platform="qq",
                media_key="qq-audio-partial",
                duration_ms=4_000,
                window_ms=2_000,
            )
            with rt.repository.transaction() as conn:
                conn.execute(
                    "UPDATE yy_media_review_jobs SET status='partial',coverage_json=? WHERE id=?",
                    (
                        json.dumps(
                            {
                                "status": "partial",
                                "tracks": {
                                    "video": {"status": "not_applicable", "gaps_ms": []},
                                    "audio": {"status": "applicable", "gaps_ms": [[2000, 4000]]},
                                },
                            }
                        ),
                        rev_p["id"],
                    ),
                )
            p_state = rt.media_reviews.get_review(rev_p["id"], scope=scope)
            assert "只完成了部分片段" in p_state["status_text"]
            assert "看完了" not in p_state["status_text"] and "听完了" not in p_state["status_text"]

            # Cancelled review wording
            rt.media_reviews.cancel_review(rev_p["id"], scope=scope)
            c_state = rt.media_reviews.get_review(rev_p["id"], scope=scope)
            assert "已取消" in c_state["status_text"]
        finally:
            await pl.terminate()

    asyncio.run(run())


def test_batch_d_qq_natural_tool_ambiguous_target_share_trigger_and_interest_action(
    tmp_path, monkeypatch, clips
):
    async def run():
        # Part 1: QQ natural conversation tool (start ambiguous -> explicit start -> follow-up text query)
        db_dir = _make_dir(tmp_path, "qq_tool")
        rt, pl = await setup(
            db_dir,
            monkeypatch,
            profile_extra={
                **clips.profile,
                "media_full_review_enabled": True,
                "max_http_attempts": 100,
            },
        )
        scope = rt.release_profile.owned_scope
        try:
            clip_bytes = _make_av_clip(
                clips.profile["ffmpeg_path"], db_dir / "two_sec_chat.mkv", duration_s=2
            )
            clip_file_1 = db_dir / "v1.mkv"
            clip_file_2 = db_dir / "v2.mkv"
            clip_file_1.write_bytes(clip_bytes)
            clip_file_2.write_bytes(clip_bytes)

            msg1 = onebot("qq-d-1", [], text="这里有两个视频，先帮我完整看一下第一个")
            parts1 = msg1.get_messages()
            msg1.get_messages = lambda: [
                *parts1,
                component("Video", clip_file_1),
                component("Video", clip_file_2),
            ]
            # Wait for ingress to read both media_ids deterministically inside tool call:
            scripted_http(
                monkeypatch,
                [
                    assistant("视频一概览红屏"),
                    assistant("视频一无台词"),
                    assistant("视频一持续音"),
                    assistant("视频二概览红屏"),
                    assistant("视频二无台词"),
                    assistant("视频二持续音"),
                    _tool_call("tc-ambig", "manage_media_review", {"action": "start"}),
                    _tool_call("tc-status", "manage_media_review", {"action": "status"}),
                    assistant("这里有两个视频，你想要我重点完整看哪一个呢？"),
                ],
            )
            await pl.ingress_event(msg1)
            await drain(rt)
            assert (await rt.send_next())["state"] == "submitted"

            db = rt.repository.connection
            media_ids = [
                r[0]
                for r in db.execute(
                    "SELECT m.id FROM yy_temporal_media m JOIN yy_evidence e ON e.id=m.evidence_id "
                    "WHERE e.external_id='qq-d-1' ORDER BY m.position ASC"
                ).fetchall()
            ]
            assert len(media_ids) == 2

            msg2 = onebot("qq-d-2", [], text="就完整看第一个吧")
            parts2 = msg2.get_messages()
            msg2.get_messages = lambda: [*parts2, component("Video", clip_file_1)]
            # Note msg2 captures its own media attachment id; pick latest media_id via helper round
            scripted_http(
                monkeypatch,
                [
                    assistant("新附件红屏概览"),
                    assistant("无台词"),
                    assistant("持续音"),
                    _tool_call(
                        "tc-start-one",
                        "manage_media_review",
                        {"action": "start", "question": "看完整并注意片尾"},
                    ),
                    assistant("好呀，我已经安排在后台完整看完这段视频了。"),
                ],
            )
            await pl.ingress_event(msg2)
            # msg2 has 1 media attachment so action="start" resolves unambiguously without media_id
            while rt.repository.connection.execute(
                "SELECT 1 FROM yy_jobs WHERE kind='ingress' AND state='pending'"
            ).fetchone():
                await rt.run_next()
            assert (await rt.send_next())["state"] == "submitted"

            qq_scope = "napcat/bot-2/group/group-456"
            rev = db.execute(
                "SELECT id,status FROM yy_media_review_jobs WHERE scope=? ORDER BY created_at DESC LIMIT 1",
                (qq_scope,),
            ).fetchone()
            assert rev is not None and rev["status"] == "queued"

            # Complete the review via MediaReviewManager (1 segment + 1 synthesis)
            scripted_http(
                monkeypatch,
                [
                    assistant("分段看到红底画面逐渐暗场"),
                    assistant("分段无对白"),
                    assistant("分段听到660Hz尾音收束"),
                    assistant(
                        json.dumps(
                            {
                                "overall_summary": "全片展示红底画面并伴随660Hz音调收束。",
                                "events": [
                                    {"segment_index": 0, "range_ms": [0, 2000], "summary": "红底暗场尾音收束"}
                                ],
                                "causal_links": [],
                                "ending_twist": "结尾暗场尾音收束",
                                "uncertainties": [],
                            },
                            ensure_ascii=False,
                        )
                    ),
                ],
            )
            assert await rt.media_reviews.run_next() is True
            assert rt.media_reviews.get_review(rev["id"], scope=qq_scope)["status"] == "complete"

            # Follow-up text-only question (NO media attached) still exposes manage_media_review and answers!
            msg3 = onebot("qq-d-3", [], text="刚才那个视频片尾发生了什么？")
            calls_followup = scripted_http(
                monkeypatch,
                [
                    _tool_call(
                        "tc-q",
                        "manage_media_review",
                        {"action": "query", "review_id": rev["id"], "question": "片尾"},
                    ),
                    assistant("我按分段看完了，结尾 0.0-2.0 秒是红底暗场搭配尾音收束。"),
                ],
            )
            await pl.ingress_event(msg3)
            while rt.repository.connection.execute(
                "SELECT 1 FROM yy_jobs WHERE kind='ingress' AND state='pending'"
            ).fetchone():
                await rt.run_next()
            assert (await rt.send_next())["state"] == "submitted"
            assert any(
                "红底暗场尾音收束" in json.dumps(c, ensure_ascii=False)
                for c in calls_followup
            )
            assert db.execute(
                "SELECT count(*) FROM yy_media_review_jobs WHERE scope!=?", (qq_scope,)
            ).fetchone()[0] == 0

            # Part 3: Autonomous Interest action-phase deep watch & tombstone revocation
            ev_int = _seed_evidence(rt, evidence_id="ev-int-vid", scope=scope, text="兴趣视频线索")
            desire_id = rt.mind.propose(
                MindSignal(
                    command_id="d-int-vid",
                    scope=scope,
                    evidence_refs=(EvidenceRef(id=ev_int["id"], revision=1),),
                    proposals=(DesireProposal(topic_key="红底长片结构", text="想深看这段视频的结构"),),
                )
            )[0]["id"]
            int_rev = rt.media_reviews.submit_interest_review(
                desire_id=desire_id,
                scope=scope,
                source_evidence_id=ev_int["id"],
                media_platform="qq",
                media_key="qq-int-vid",
                question="深看兴趣视频",
                duration_ms=2_000,
                window_ms=2_000,
            )
            assert int_rev["notify_on_complete"] is False

            def int_resolver(_r, seg):
                return TemporalInput(
                    position=0,
                    origin={"kind": "local", "media_type": "video"},
                    original=clip_bytes,
                    id="int-clip-0",
                )

            scripted_http(
                monkeypatch,
                [
                    assistant("兴趣审阅：红底转场"),
                    assistant("兴趣审阅：无台词"),
                    assistant("兴趣审阅：音调稳定"),
                    assistant(
                        json.dumps(
                            {
                                "overall_summary": "确认该短片采用极简红底配纯音调。",
                                "events": [
                                    {"segment_index": 0, "range_ms": [0, 2000], "summary": "红底配纯音调"}
                                ],
                                "causal_links": [],
                                "ending_twist": "",
                                "uncertainties": [],
                            },
                            ensure_ascii=False,
                        )
                    ),
                ],
            )
            assert (
                await rt.media_reviews.run_next(segment_source_resolver=int_resolver)
                is True
            )
            ret = rt.media_reviews.record_review_to_interest(
                int_rev["id"],
                desire_id=desire_id,
                scope=scope,
                interest_effect="satisfied",
            )
            assert ret["desire_id"] == desire_id and "极简红底" in ret["revisable_view"]
            assert db.execute(
                "SELECT COUNT(*) FROM yy_speeches WHERE cause_id=?",
                (f"media-review-notify:{int_rev['id']}",),
            ).fetchone()[0] == 0
            try:
                rt.media_reviews.get_review(int_rev["id"], scope="official/app-123/group/other")
                raise AssertionError("cross scope must fail")
            except StoreError as err:
                assert err.code == "SCOPE_DENIED"
            await rt.evidence.tombstone(
                command_id="tomb-int-vid",
                evidence_id=ev_int["id"],
                scope=scope,
                expected_revision=1,
            )
            assert rt.media_reviews.get_review(int_rev["id"], scope=scope)["status"] == "source_invalidated"
        finally:
            await pl.terminate()

        # Part 2: Bilibili share auto-enqueue: off vs on (each in its own isolated runtime DB)
        share_actor = Actor(platform_instance="official", account_id="user-openid", kind="member")
        share_key = AccountKey(
            "qq_official",
            "official",
            "app-123",
            "group_member_openid",
            "group-456",
            "user-openid",
        )

        rt_off, pl_off = await setup(
            _make_dir(tmp_path, "share_off"),
            monkeypatch,
            profile_extra={**clips.profile, "media_full_review_enabled": False, "media_full_review_on_share": False},
        )
        try:
            rt_off.share_visits = MessageShareQueue(rt_off, FakeBilibili())
            _stub_media_observation(rt_off)
            scripted_http(
                monkeypatch,
                [assistant(json.dumps({"speak": True, "text": "先看下开头。"}, ensure_ascii=False))],
            )
            await rt_off.accept(
                scope=rt_off.release_profile.owned_scope,
                actor=share_actor,
                external_id="sh-off-1",
                text="[哔哩哔哩分享]《回顾》 https://b23.tv/SHARE1",
                directed=True,
                m3x_route={
                    "account": share_key,
                    "source_id": "sh-off-1",
                    "target": "group-456",
                    "binding_revision": 1,
                    "deadline": rt_off.clock() + 60_000,
                },
                bilibili_shares=({"url": "https://b23.tv/SHARE1", "title": "回顾"},),
            )
            message = rt_off.repository.connection.execute(
                "SELECT * FROM yy_evidence WHERE external_id='sh-off-1'"
            ).fetchone()
            assert rt_off.share_visits.request_observation(message, "")[0]["status"] == "pending"
            assert await rt_off.share_visits.run_next() is True
            assert (
                rt_off.repository.connection.execute(
                    "SELECT COUNT(*) FROM yy_media_review_jobs"
                ).fetchone()[0]
                == 0
            )
        finally:
            await pl_off.terminate()

        rt_on, pl_on = await setup(
            _make_dir(tmp_path, "share_on"),
            monkeypatch,
            profile_extra={
                **clips.profile,
                "media_full_review_enabled": True,
                "media_full_review_on_share": True,
            },
        )
        try:
            rt_on.share_visits = MessageShareQueue(rt_on, FakeBilibili())
            _stub_media_observation(rt_on)
            scripted_http(
                monkeypatch,
                [
                    assistant(
                        json.dumps(
                            {"speak": True, "text": "开头看完了，后台再慢慢看完整。"},
                            ensure_ascii=False,
                        )
                    )
                ],
            )
            await rt_on.accept(
                scope=rt_on.release_profile.owned_scope,
                actor=share_actor,
                external_id="sh-on-1",
                text="[哔哩哔哩分享]《回顾》 https://b23.tv/SHARE1",
                directed=True,
                m3x_route={
                    "account": share_key,
                    "source_id": "sh-on-1",
                    "target": "group-456",
                    "binding_revision": 1,
                    "deadline": rt_on.clock() + 60_000,
                },
                bilibili_shares=({"url": "https://b23.tv/SHARE1", "title": "回顾"},),
            )
            message = rt_on.repository.connection.execute(
                "SELECT * FROM yy_evidence WHERE external_id='sh-on-1'"
            ).fetchone()
            assert rt_on.share_visits.request_observation(message, "")[0]["status"] == "pending"
            assert await rt_on.share_visits.run_next() is True
            auto_jobs = rt_on.repository.connection.execute(
                "SELECT media_platform,media_key,duration_ms,notify_on_complete FROM yy_media_review_jobs"
            ).fetchall()
            assert len(auto_jobs) == 1
            assert tuple(auto_jobs[0]) == ("bilibili", "BV1uVH56jEFf#cid:2", 546_000, 0)
        finally:
            await pl_on.terminate()

    asyncio.run(run())


def test_batch_d_activity_view_readonly_and_frontend_dom_render(tmp_path, monkeypatch, clips):
    views_dir = Path(__file__).resolve().parent.parent / "views" / "盈盈面板"
    html_text = (views_dir / "index.html").read_text(encoding="utf-8")
    js_path = views_dir / "activity.js"
    for req_id in (
        "media-full-review-section",
        "media-review-badge",
        "media-review-caption",
        "media-reviews",
        "media-reviews-empty",
    ):
        assert f'id="{req_id}"' in html_text

    async def run():
        db_dir = _make_dir(tmp_path, "act_ui_d")
        rt, pl = await setup(
            db_dir,
            monkeypatch,
            profile_extra={
                **clips.profile,
                "media_full_review_enabled": True,
                "media_full_review_on_share": True,
            },
        )
        scope = rt.release_profile.owned_scope
        try:
            clip_bytes = _make_av_clip(
                clips.profile["ffmpeg_path"], db_dir / "ui_clip.mkv", duration_s=4
            )
            ev1 = _seed_evidence(rt, evidence_id="ev-ui-d1", scope=scope, text="完成示例视频")
            ev2 = _seed_evidence(rt, evidence_id="ev-ui-d2", scope=scope, text="部分示例视频")
            ev3 = _seed_evidence(rt, evidence_id="ev-ui-d3", scope=scope, text="取消示例视频")

            r1 = rt.media_reviews.submit_review(
                scope=scope,
                account_id="official/app-123",
                source_evidence_id=ev1["id"],
                media_platform="bilibili",
                media_key="BV1uVH56jEFf#cid:10",
                request_text="主线剧情回顾",
                duration_ms=2_000,
                window_ms=2_000,
                notify_on_complete=True,
            )
            scripted_http(
                monkeypatch,
                [
                    assistant("UI完成段画面"),
                    assistant("UI完成段无对白"),
                    assistant("UI完成段纯音调"),
                    assistant(
                        json.dumps(
                            {
                                "overall_summary": "完整串联了主线起承转合。",
                                "events": [
                                    {"segment_index": 0, "range_ms": [0, 2000], "summary": "主线开端与收束"}
                                ],
                                "causal_links": [],
                                "ending_twist": "片尾呼应标题",
                                "uncertainties": [],
                            },
                            ensure_ascii=False,
                        )
                    ),
                ],
            )
            assert await rt.media_reviews.run_next(
                segment_source_resolver=lambda _r, _s: TemporalInput(
                    position=0,
                    origin={"kind": "local", "media_type": "video"},
                    original=clip_bytes[:],
                    id="ui-clip-0",
                )
            ) is True

            r2 = rt.media_reviews.submit_review(
                scope=scope,
                account_id="official/app-123",
                source_evidence_id=ev2["id"],
                media_platform="qq",
                media_key="qq-partial-2",
                request_text="局部缺口视频",
                duration_ms=4_000,
                window_ms=2_000,
            )
            with rt.repository.transaction() as conn:
                conn.execute(
                    "UPDATE yy_media_review_jobs SET status='partial',coverage_json=? WHERE id=?",
                    (
                        json.dumps(
                            {
                                "status": "partial",
                                "tracks": {
                                    "video": {"status": "applicable", "gaps_ms": []},
                                    "audio": {"status": "applicable", "gaps_ms": [[2000, 4000]]},
                                },
                            }
                        ),
                        r2["id"],
                    ),
                )

            r3 = rt.media_reviews.submit_review(
                scope=scope,
                account_id="official/app-123",
                source_evidence_id=ev3["id"],
                media_platform="qq",
                media_key="qq-cancel-3",
                request_text="被取消视频",
                duration_ms=2_000,
                window_ms=2_000,
            )
            rt.media_reviews.cancel_review(r3["id"], scope=scope)

            db = rt.repository.connection
            before_changes = db.total_changes
            act = read_activity(rt)
            assert db.total_changes == before_changes
            mfr = act["media_full_review"]
            assert mfr["enabled"] is True and mfr["on_share"] is True
            assert mfr["status_counts"]["complete"] == 1
            assert mfr["status_counts"]["partial"] == 1
            assert mfr["status_counts"]["cancelled"] == 1

            node_bin = shutil.which("node")
            assert node_bin is not None
            payload_json = json.dumps({"state": "ready", "activity": act}, ensure_ascii=False)
            smoke_script = f"""
const fs = require("fs");
const vm = require("vm");
const code = fs.readFileSync({json.dumps(str(js_path))}, "utf8");
const elements = new Map();
function makeEl(tag, id = "") {{
  const el = {{
    tagName: String(tag).toUpperCase(),
    id,
    className: "",
    textContent: "",
    value: "all",
    checked: false,
    disabled: false,
    hidden: false,
    open: false,
    style: {{}},
    dataset: {{}},
    children: [],
    append(...nodes) {{
      for (const n of nodes) {{
        this.children.push(typeof n === "string" ? makeText(n) : n);
      }}
    }},
    replaceChildren(...nodes) {{
      this.children = [];
      this.append(...nodes);
    }},
    addEventListener() {{}},
    focus() {{}},
    querySelectorAll(sel) {{
      const out = [];
      const walk = (n) => {{
        for (const c of n.children || []) {{
          if (sel === "details[open]" && c.tagName === "DETAILS" && c.open) out.push(c);
          walk(c);
        }}
      }};
      walk(this);
      return out;
    }},
    querySelector(sel) {{
      let found = null;
      const walk = (n) => {{
        for (const c of n.children || []) {{
          if (found) return;
          if (c.tagName === sel.toUpperCase()) {{ found = c; return; }}
          walk(c);
        }}
      }};
      walk(this);
      return found;
    }},
    closest() {{ return null; }},
    contains() {{ return false; }},
  }};
  if (id) elements.set(id, el);
  return el;
}}
function makeText(txt) {{
  return {{ tagName: "#TEXT", textContent: String(txt), children: [] }};
}}
function allText(el) {{
  if (!el) return "";
  let s = el.textContent || "";
  for (const c of el.children || []) s += " " + allText(c);
  return s.trim();
}}
for (const id of [
  "core-state", "exploration", "observed", "notice", "snapshot",
  "next-review", "review-detail", "waiting-reviews", "running-tasks",
  "origin", "task-caption", "tasks-empty", "tasks",
  "interests-empty", "interests", "opportunities-empty", "opportunities",
  "works-empty", "works", "auto", "refresh",
  "ai-caption", "ai-badge", "help-requests-empty", "help-requests",
  "result-returns-empty", "result-returns", "preferences-empty", "preferences",
  "preference-history-empty", "preference-history",
  "media-review-badge", "media-review-caption", "media-reviews-empty", "media-reviews",
  "handoffs", "handoffs-empty"
]) makeEl("div", id);

const ctx = {{
  document: {{
    hidden: false,
    activeElement: null,
    getElementById: (id) => elements.get(id) || null,
    createElement: (tag) => makeEl(tag),
    addEventListener() {{}},
  }},
  window: {{ parent: null }},
  Intl,
  Number,
  Set,
  Array,
  Object,
  setTimeout: () => 0,
  clearTimeout: () => {{}},
}};
ctx.window.window = ctx.window;
vm.runInNewContext(code, ctx);
ctx.render({payload_json});

const badge = elements.get("media-review-badge").textContent;
const caption = elements.get("media-review-caption").textContent;
const list = elements.get("media-reviews");
const listText = allText(list);
const emptyHidden = elements.get("media-reviews-empty").hidden;
if (!badge.includes("分享触发")) throw new Error("unexpected badge: " + badge);
if (!caption.includes("完整看完 1")) throw new Error("unexpected caption: " + caption);
if (list.children.length !== 3) throw new Error("expected 3 media review rows, got " + list.children.length);
if (!emptyHidden) throw new Error("empty hint should be hidden");
for (const needle of ["BV1uVH56jEFf#cid:10", "完整看完", "完整串联了主线起承转合", "部分完成", "声音有缺口", "已取消"]) {{
  if (!listText.includes(needle)) throw new Error("missing in media review render: " + needle);
}}

// Empty render check
ctx.render({{ state: "ready", activity: {{ ...{payload_json}.activity, media_full_review: {{ enabled: false, on_share: false, status_counts: {{}}, recent_reviews: [] }} }} }});
if (elements.get("media-reviews").children.length !== 0) throw new Error("expected empty list");
if (elements.get("media-reviews-empty").hidden !== false) throw new Error("expected empty hint visible");
"""
            res = subprocess.run(
                [node_bin, "-e", smoke_script],
                capture_output=True,
                text=True,
                encoding="utf-8",
                check=True,
            )
            assert res.returncode == 0
        finally:
            await pl.terminate()

    asyncio.run(run())
