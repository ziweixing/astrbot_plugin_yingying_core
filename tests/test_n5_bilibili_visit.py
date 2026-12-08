"""A Bilibili SDK boundary fixture, actual media bytes, and the shared runtime."""

import asyncio
import json
import struct
import subprocess
from ipaddress import ip_address
from urllib.parse import urlsplit

import pytest
import test_temporal_media_m2
from astrbot_plugin_yingying_core.activity_view import read_activity
from astrbot_plugin_yingying_core.adapters import bilibili_video
from astrbot_plugin_yingying_core.adapters.bilibili_video import comment_reply
from astrbot_plugin_yingying_core.store import StoreError
from test_f1_accounts import onebot
from test_f2_memory_tool import scripted_http
from test_images_m1 import assistant, setup
from test_m3x_qq_native import drain
from test_n3_works import message, reopen
from test_temporal_media_m2 import RGB_frames, assert_sound, inspect_media


BV = "BV1uVH56jEFf"
CID = 43045358228
OWN_UID = 701
AUTHOR = 777
RPID = 987654321
TITLE = "双色实验与固定音调"
TEXT = "红蓝切换时那段持续音让两块颜色连在一起了。"
QQ_LINE = "记住：双色实验原本只在这个 QQ 群里讨论"
QQ_VIEW = "我从 QQ 的讨论得到一个想法：双色实验可以用声音衬托色彩"
clips = test_temporal_media_m2.clips


def install_sdk(monkeypatch, *, result, media=None, dash=None):
    sdk = pytest.importorskip("bilibili_api")
    from bilibili_api.utils import network

    aid = sdk.bvid2aid(BV)
    posts, reads = [], []

    class Client:
        async def request(
            self, *, method, url, params, data, cookies, allow_redirects=True, **kwargs
        ):
            path = urlsplit(url).path
            if path == "/x/space/myinfo":
                assert method == "GET" and cookies["SESSDATA"] == "offline-session"
                body = {"mid": OWN_UID}
            elif path == "/x/web-interface/view":
                assert method == "GET" and params["bvid"] == BV
                body = {
                    "bvid": BV,
                    "aid": aid,
                    "title": TITLE,
                    "desc": "在短片中对照颜色和声音。",
                    "owner": {"mid": AUTHOR, "name": "同名作者"},
                    "pubdate": 1784114238,
                    "pages": [
                        {"page": 2, "cid": 999999, "part": "后续"},
                        {"page": 1, "cid": CID, "part": "色块切换"},
                    ],
                }
            elif path == "/x/player/wbi/playurl":
                assert method == "GET" and params["cid"] == CID
                assert params["avid"] == aid and params["platform"] == "html5"
                assert params["w_rid"]
                body = dash or (
                    {"durl": [{"url": "https://fixture.bilivideo.com/signed.mp4"}]}
                    if media
                    else {}
                )
            elif path == "/x/player/wbi/v2":
                assert method == "GET" and params["cid"] == CID
                body = {"subtitles": []}
            elif path == "/x/v2/reply/add":
                assert method == "POST" and not allow_redirects
                assert data["type"] == 1 and data["oid"] == aid
                assert "root" not in data and "parent" not in data
                assert data["csrf"] == data["csrf_token"] == "offline-csrf"
                assert params["w_rid"] and cookies["SESSDATA"] == "offline-session"
                posts.append(data["message"])
                if result == "timeout":
                    raise TimeoutError("connection lost after submission")
                body = {"rpid": RPID, "rpid_str": str(RPID)}
            elif path == "/x/v2/reply":
                assert method == "GET" and params["oid"] == aid and params["pn"] == 1
                assert cookies["SESSDATA"] == ""
                reads.append(path)
                body = {
                    "replies": [
                        {
                            "rpid": RPID,
                            "oid": aid,
                            "mid": OWN_UID if result == "confirmed" else AUTHOR,
                            "state": 0,
                            "parent": 0,
                            "root": 0,
                            "type": 1,
                        }
                    ]
                }
            else:
                pytest.fail(f"Unexpected SDK request {method} {path}")
            return network.BiliAPIResponse(
                200, {}, {}, json.dumps({"code": 0, "data": body}).encode(), url
            )

    async def get_key(_credential):
        return "0123456789abcdef" * 2

    async def get_buvid():
        return "fixture-buvid3", "fixture-buvid4"

    async def download(url, *, limit, headers):
        assert url == "https://fixture.bilivideo.com/signed.mp4"
        assert headers["Referer"] == f"https://www.bilibili.com/video/{BV}/?p=1"
        assert headers["User-Agent"]
        assert len(media) < limit
        return url, "video/mp4", media

    monkeypatch.setattr(network, "get_wbi_mixin_key", get_key)
    monkeypatch.setattr(network, "get_buvid", get_buvid)
    monkeypatch.setattr(network, "get_client", Client)
    monkeypatch.setattr(sdk, "get_client", Client)
    if dash is None:
        monkeypatch.setattr(bilibili_video, "fetch_web_resource", download)
    return aid, posts, reads


def ffmpeg(clips, *args):
    subprocess.run(
        [clips.profile["ffmpeg_path"], "-v", "error", *map(str, args)],
        check=True,
        capture_output=True,
    )


@pytest.fixture
def progressive_mp4(tmp_path, clips):
    path = tmp_path / "progressive.mp4"
    ffmpeg(clips, "-i", clips.video, "-c:v", "copy", "-c:a", "aac", path)
    return path.read_bytes()


@pytest.fixture
def dash_fixture(tmp_path, clips):
    common = ("-movflags", "+empty_moov+default_base_moof+frag_keyframe+global_sidx")
    video, audio = tmp_path / "video.m4s", tmp_path / "audio.m4s"
    ffmpeg(
        clips,
        "-f",
        "lavfi",
        "-i",
        "color=red:s=64x48:r=4:d=22",
        "-f",
        "lavfi",
        "-i",
        "color=blue:s=64x48:r=4:d=22",
        "-filter_complex",
        "[0:v][1:v]concat=n=2:v=1:a=0",
        "-c:v",
        "libx264",
        "-threads",
        1,
        "-g",
        8,
        "-bf",
        2,
        *common,
        "-f",
        "mp4",
        video,
    )
    ffmpeg(
        clips,
        "-f",
        "lavfi",
        "-i",
        "sine=f=660:d=44",
        "-c:a",
        "aac",
        "-frag_duration",
        1900000,
        *common,
        "-f",
        "mp4",
        audio,
    )
    streams, data = {}, {}
    for kind, path, codec in (
        ("video", video, "avc1.64000A"),
        ("audio", audio, "mp4a.40.2"),
    ):
        blob, offset = path.read_bytes(), 0
        while True:
            size, box = struct.unpack_from(">I4s", blob, offset)
            if box == b"sidx":
                break
            offset += size
        url = f"https://fixture.bilivideo.com/{kind}.m4s"
        data[url] = blob
        streams[kind] = [
            {
                "id": 16 if kind == "video" else 30216,
                "codecs": codec,
                "bandwidth": 80000,
                "base_url": url,
                "segment_base": {
                    "initialization": f"0-{offset - 1}",
                    "index_range": f"{offset}-{offset + size - 1}",
                },
            }
        ]
    return {
        "timelength": 44000,
        "is_preview": 0,
        "dash": {"duration": 44, **streams},
    }, data


def serve_ranges(monkeypatch, data, requested, *, ignore_range=False):
    from astrbot_plugin_yingying_core import temporal_media

    model_session = temporal_media.aiohttp.ClientSession

    class RangeResponse:
        status = 200 if ignore_range else 206
        content_type = "video/mp4"

        def __init__(self, url, start, end):
            self.url = url
            self.headers = {"Content-Range": f"bytes {start}-{end}/{len(data[url])}"}
            self.body = data[url][start : end + 1]
            self.content = self

        async def iter_chunked(self, _size):
            assert not ignore_range, "A whole-file CDN response must not be consumed"
            yield self.body

        async def __aenter__(self):
            return self

        async def __aexit__(self, *_):
            return False

    class RangeSession:
        def __new__(cls, **kwargs):
            if "connector" not in kwargs:
                return model_session(**kwargs)
            return super().__new__(cls)

        def __init__(self, *, connector, headers, trust_env, **kwargs):
            assert trust_env is False and connector
            assert headers["Referer"] == f"https://www.bilibili.com/video/{BV}/?p=1"
            assert headers["Accept-Encoding"] == "identity"
            assert "Cookie" not in headers
            self.start, self.end = map(
                int, headers["Range"].removeprefix("bytes=").split("-")
            )
            self.connector = connector

        async def __aenter__(self):
            return self

        async def __aexit__(self, *_):
            await self.connector.close()

        def get(self, url, *, allow_redirects):
            assert not allow_redirects and 0 <= self.start < self.end < len(data[url])
            requested.append((url, self.start, self.end))
            return RangeResponse(url, self.start, self.end)

    monkeypatch.setattr(temporal_media.aiohttp, "ClientSession", RangeSession)


async def open_visit(tmp_path, monkeypatch, clip_profile, *, read_only=False):
    cookie = tmp_path / "n5-cookie.json"
    cookie.write_text(
        json.dumps({"sessdata": "offline-session", "bili_jct": "offline-csrf"}),
        encoding="utf-8",
    )
    return await setup(
        tmp_path,
        monkeypatch,
        memory=True,
        profile_extra={
            **clip_profile,
            "n5_bilibili": {
                "cookie_path": str(cookie),
                "expected_uid": str(OWN_UID),
                "bvid": BV,
                "read_only": read_only,
            },
        },
    )


@pytest.mark.parametrize("outcome", ("confirmed", "submitted", "timeout", "keep"))
def test_n5_visit_observes_actual_media_and_reuses_delivery_after_restart(
    tmp_path, monkeypatch, clips, progressive_mp4, outcome
):
    async def run():
        aid, posts, reads = install_sdk(
            monkeypatch, result=outcome, media=progressive_mp4
        )
        runtime, plugin = await open_visit(tmp_path, monkeypatch, clips.profile)
        db = runtime.repository.connection
        assert runtime.n5 is not None and runtime.m6 is None
        if outcome == "confirmed":
            native = onebot(
                "prior-qq-experience",
                [],
                text=QQ_LINE,
                actor=str(AUTHOR),
                directed=False,
            )
            native.get_sender_name = lambda: "同名作者"
            silence = scripted_http(
                monkeypatch, [message({"speak": False, "text": "", "desire": None})]
            )
            await plugin.ingress_event(native)
            await drain(runtime)
            assert len(silence) == 1 and await runtime.send_next() is None
            root = db.execute(
                "SELECT id FROM yy_evidence WHERE external_id='prior-qq-experience'"
            ).fetchone()[0]
            scripted_http(
                monkeypatch,
                [
                    message(
                        {
                            "claims": [],
                            "episodes": [],
                            "desire_candidates": [],
                            "reflections": [
                                {
                                    "category": "view",
                                    "topic": "双色实验",
                                    "text": QQ_VIEW,
                                    "support": [
                                        {"evidence_id": root, "quote": QQ_LINE}
                                    ],
                                }
                            ],
                        }
                    )
                ],
            )
            assert (
                runtime.schedule_maintenance() and await runtime.run_maintenance_next()
            )
            assert db.execute(
                "SELECT 1 FROM yy_projection_dependencies d JOIN yy_reflection_details r "
                "ON r.projection_id=d.projection_id WHERE d.source_id=? AND r.category='view'",
                (root,),
            ).fetchone()

        async def before_response(index):
            if index == 4:
                assert db.execute(
                    "SELECT source_evidence_id FROM yy_bilibili_visits"
                ).fetchone()

        calls = scripted_http(
            monkeypatch,
            [
                assistant("实际抽帧：先红后蓝"),
                assistant("没有可辨认的台词"),
                assistant("听到持续音调"),
                message(
                    {"action": "keep"}
                    if outcome == "keep"
                    else {"action": "comment", "text": TEXT}
                ),
            ],
            before_response=before_response,
        )
        assert await runtime.n5.run_next()
        assert len(calls) == 4
        frames = RGB_frames(calls[0])
        assert frames[0][1][0] > 200 and frames[-1][1][2] > 200
        assert_sound(calls[1], "asr-fixture")
        assert_sound(calls[2], "audio-fixture")
        assert "trusted fixture persona" in calls[3]["messages"][0]["content"]
        if outcome == "confirmed":
            decision = json.dumps(calls[3]["messages"], ensure_ascii=False)
            assert QQ_VIEW in decision and QQ_LINE not in decision
            assert "napcat/bot-2/group/group-456" in decision
        evidence = db.execute(
            "SELECT v.source_evidence_id AS id, v.aid, v.cid, e.scope, e.payload_ref "
            "FROM yy_bilibili_visits v JOIN yy_evidence e ON e.id=v.source_evidence_id"
        ).fetchone()
        assert (evidence["aid"], evidence["cid"]) == (aid, CID)
        source = json.loads(
            runtime.payloads.read(evidence["payload_ref"], scope=evidence["scope"])
        )
        assert source["source"]["author_id"] == f"bilibili/{AUTHOR}"
        assert source["source"]["self_account_id"] == f"bilibili/{OWN_UID}"
        assert source["source"]["bvid"] == BV and source["source"]["page"] == 1
        assert source["text_coverage"] == ["title", "description", "part_title"]
        coverage = source["temporal_coverage"]
        assert len(coverage["windows"]) == 1
        assert coverage["windows"][0]["start"] == 0.0
        assert (
            len(coverage["windows"][0]["modalities"]["frames"]["frame_times"]) >= 2
        )
        assert coverage["windows"][0]["modalities"]["audio"]["clip_range"] == [0, 2.0]
        assert source["transcript"] is None
        assert "先红后蓝" in calls[3]["messages"][-1]["content"]
        assert not posts and await runtime.send_next() is None

        if outcome == "keep":
            assert not await runtime.n5.run_next()
            assert (
                db.execute("SELECT operation_id FROM yy_task_steps").fetchone()[0]
                == "keep"
            )
            assert db.execute("SELECT count(*) FROM yy_speeches").fetchone()[0] == 0
        else:
            assert await runtime.n5.run_next()
            assert posts == [TEXT]
            assert bool(reads) == (outcome != "timeout")
            expected = "uncertain" if outcome == "timeout" else outcome
            assert (
                db.execute("SELECT state FROM yy_delivery_attempts").fetchone()[0]
                == expected
            )
            receipt_kinds = {
                row[0] for row in db.execute("SELECT kind FROM yy_delivery_receipts")
            }
            assert receipt_kinds == (
                {"unknown"}
                if outcome == "timeout"
                else {"submitted", "confirmed"}
                if outcome == "confirmed"
                else {"submitted"}
            )
            runtime, plugin = await reopen(plugin, tmp_path / "profile.json")
            db = runtime.repository.connection
            assert not await runtime.n5.run_next()
            assert posts == [TEXT]
            assert db.execute("SELECT count(*) FROM yy_tasks").fetchone()[0] == 1
            assert (
                db.execute("SELECT state FROM yy_delivery_attempts").fetchone()[0]
                == expected
            )

        if outcome == "confirmed":
            calls = scripted_http(monkeypatch, [assistant("我看过开头片段。")])
            await plugin.ingress_event(
                onebot("recall", [], text=f"B站 {TITLE} {BV}", actor=str(AUTHOR))
            )
            await drain(runtime)
            prompt = json.dumps(calls[0]["messages"], ensure_ascii=False)
            assert "trusted fixture persona" in prompt
            assert "实际抽帧：先红后蓝" in prompt
            assert "独立的公开评论列表" in prompt
            assert f"bilibili/{OWN_UID}/video/{BV}" in prompt
            assert (
                db.execute(
                    "SELECT count(*) FROM yy_person_accounts WHERE platform_instance='bilibili'"
                ).fetchone()[0]
                == 0
            )
            await runtime.evidence.tombstone(
                command_id="delete-n5-source",
                evidence_id=evidence["id"],
                scope=evidence["scope"],
                expected_revision=1,
            )
            assert (
                db.execute("SELECT count(*) FROM yy_temporal_media").fetchone()[0] == 0
            )
            await runtime.n5.run_next()
            assert (
                db.execute("SELECT count(*) FROM yy_delivery_receipts").fetchone()[0]
                == 2
            )
            calls = scripted_http(monkeypatch, [assistant("我现在想不起来。")])
            await plugin.ingress_event(
                onebot("recall-after-delete", [], text=f"B站 {TITLE} {BV}")
            )
            await drain(runtime)
            prompt = json.dumps(calls[0]["messages"], ensure_ascii=False)
            assert (
                "实际抽帧：先红后蓝" not in prompt
                and "独立的公开评论列表" not in prompt
            )
        await plugin.terminate()

    asyncio.run(run())


def test_n5_read_only_archives_then_reuses_one_observation_for_one_comment(
    tmp_path, monkeypatch, clips, progressive_mp4
):
    async def run():
        _, posts, _ = install_sdk(
            monkeypatch, result="confirmed", media=progressive_mp4
        )
        runtime, plugin = await open_visit(
            tmp_path, monkeypatch, clips.profile, read_only=True
        )
        profile_path = tmp_path / "profile.json"
        config = json.loads(profile_path.read_text(encoding="utf-8"))

        async def restart(plugin, *, read_only):
            config["n5_bilibili"]["read_only"] = read_only
            profile_path.write_text(json.dumps(config), encoding="utf-8")
            return await reopen(plugin, profile_path)

        calls = scripted_http(
            monkeypatch,
            [
                assistant("实际抽帧：先红后蓝"),
                assistant("台词无"),
                assistant("持续音调"),
            ],
        )
        assert await runtime.n5.run_next()
        assert len(calls) == 3
        db = runtime.repository.connection
        assert db.execute("SELECT count(*) FROM yy_speeches").fetchone()[0] == 0
        assert db.execute("SELECT operation_id FROM yy_task_steps").fetchone()[0] == (
            "keep_read_only"
        )
        source = db.execute(
            "SELECT source_evidence_id FROM yy_bilibili_visits"
        ).fetchone()[0]

        runtime, plugin = await restart(plugin, read_only=False)
        calls = scripted_http(
            monkeypatch, [message({"action": "comment", "text": TEXT})]
        )
        assert await runtime.n5.run_next()
        assert len(calls) == 1
        assert "先红后蓝" in calls[0]["messages"][-1]["content"]
        assert not posts

        runtime, plugin = await restart(plugin, read_only=True)
        db = runtime.repository.connection
        assert db.execute("SELECT count(*) FROM yy_speeches").fetchone()[0] == 1
        assert not await runtime.n5.run_next()
        assert not posts

        runtime, plugin = await restart(plugin, read_only=False)
        assert await runtime.n5.run_next()
        assert posts == [TEXT]
        assert not await runtime.n5.run_next()
        db = runtime.repository.connection
        assert db.execute("SELECT count(*) FROM yy_tasks").fetchone()[0] == 1
        assert (
            db.execute("SELECT source_evidence_id FROM yy_bilibili_visits").fetchone()[
                0
            ]
            == source
        )
        assert (
            db.execute("SELECT state FROM yy_delivery_attempts").fetchone()[0]
            == "confirmed"
        )
        await plugin.terminate()

    asyncio.run(run())


def test_n5_unavailable_video_keeps_text_without_posting(tmp_path, monkeypatch):
    async def run():
        _, posts, reads = install_sdk(monkeypatch, result="confirmed", media=None)
        runtime, plugin = await open_visit(tmp_path, monkeypatch, {})
        calls = scripted_http(monkeypatch, [])
        runtime.background = asyncio.create_task(runtime._serve())
        db = runtime.repository.connection
        async with asyncio.timeout(5):
            while not db.execute(
                "SELECT 1 FROM yy_tasks WHERE state='succeeded'"
            ).fetchone():
                await asyncio.sleep(0.01)
        runtime.background.cancel()
        await asyncio.gather(runtime.background, return_exceptions=True)
        row = db.execute(
            "SELECT e.scope,e.payload_ref,s.operation_id FROM yy_task_steps s JOIN yy_evidence e ON e.id=s.result_ref"
        ).fetchone()
        body = json.loads(runtime.payloads.read(row["payload_ref"], scope=row["scope"]))
        assert body["source"]["title"] == TITLE
        assert body["temporal_coverage"] == {
            "windows": [
                {"start": 0.0, "end": 20, "frame_count": 4, "modalities": {}}
            ]
        }
        assert "transcript" not in body or body["transcript"] is None
        assert row["operation_id"] == "keep_frames_unavailable"
        task = read_activity(runtime)["tasks"][0]
        assert (task["origin"], task["capability"], task["outcome"]) == (
            "configured", "bilibili_visit", "keep_frames_unavailable"
        )
        assert task["result_id"] and task["delivery_state"] is None
        assert not await runtime.n5.run_next()
        assert not calls and not posts and not reads
        await plugin.terminate()

    asyncio.run(run())


def test_n5_dash_read_only_and_qq_inspection_share_original_timeline(
    tmp_path, monkeypatch, clips, dash_fixture
):
    async def run():
        playurl, data = dash_fixture
        aid, posts, reads = install_sdk(monkeypatch, result="confirmed", dash=playurl)
        runtime, plugin = await open_visit(
            tmp_path, monkeypatch, clips.profile, read_only=True
        )
        requests = []

        def replies(*responses):
            calls = scripted_http(monkeypatch, responses)
            serve_ranges(monkeypatch, data, requests)
            return calls

        calls = replies(
            assistant("开头是红色"),
            assistant("开头没有可辨台词"),
            assistant("开头有持续音"),
        )
        assert await runtime.n5.run_next()
        db = runtime.repository.connection
        row = db.execute("SELECT * FROM yy_temporal_media").fetchone()
        media_id, evidence_id = row["id"], row["evidence_id"]
        origin = json.loads(row["origin_json"])
        assert (origin["bvid"], origin["aid"], origin["cid"]) == (BV, aid, CID)
        assert row["original"] is None and origin["delivery"] == "dash"
        assert (
            db.execute("SELECT operation_id FROM yy_task_steps").fetchone()[0]
            == "keep_read_only"
        )
        (overview,) = json.loads(row["observations_json"]).values()
        assert overview["duration"] == 44 and overview["inspection_window"] == [0, 20]
        assert overview["modalities"]["subtitles"] == {"status": "no_track"}
        assert all(rgb[0] > 200 for _, rgb in RGB_frames(calls[0]))
        assert_sound(calls[1], "asr-fixture")
        assert_sound(calls[2], "audio-fixture")
        assert overview["modalities"]["audio"]["clip_range"] == pytest.approx(
            [0, 20], abs=0.003
        )
        assert len(requests) == 4 and not posts and not reads
        opening = {url: (left, right) for url, left, right in requests if left > 0}
        assert all(
            end < len(data[url]) // 2 + 1000 for url, (_, end) in opening.items()
        )

        calls = replies(
            inspect_media(
                media_id,
                start=27.25,
                end=31.5,
                modalities=["frames", "transcript", "audio"],
            ),
            assistant("补看片段是蓝色"),
            assistant("后段没有可辨台词"),
            assistant("后段仍有持续音"),
            assistant("这段画面是蓝色。"),
        )
        await plugin.ingress_event(
            onebot("dash-followup", [], text=f"请补看 B站 {BV} 的27秒后")
        )
        await drain(runtime)
        assert any(
            tool["function"]["name"] == "inspect_media" for tool in calls[0]["tools"]
        )
        assert "开头是红色" in json.dumps(calls[0]["messages"], ensure_ascii=False)
        assert all(rgb[2] > 200 for _, rgb in RGB_frames(calls[1]))
        assert_sound(calls[2], "asr-fixture")
        assert_sound(calls[3], "audio-fixture")
        row = db.execute("SELECT * FROM yy_temporal_media").fetchone()
        assert row["id"] == media_id and row["evidence_id"] == evidence_id
        _, later = json.loads(row["observations_json"]).values()
        assert later["inspection_window"] == [27.25, 31.5] and later["duration"] == 44
        assert all(
            27.25 <= time < 31.5
            for time in later["modalities"]["frames"]["frame_times"]
        )
        assert later["modalities"]["frames"]["unsampled_between_frames"]
        for mode in ("audio", "transcript"):
            assert later["modalities"][mode]["clip_range"] == pytest.approx(
                [27.25, 31.5], abs=0.003
            )
            assert (
                "27.25..31.5"
                in calls[2 if mode == "transcript" else 3]["messages"][0]["content"][0][
                    "text"
                ]
            )
        assert len(requests) == 8
        assert all(left > opening[url][1] for url, left, _ in requests[4:] if left > 0)
        assert "补看片段是蓝色" in json.dumps(calls[-1]["messages"], ensure_ascii=False)
        stored_note = db.execute(
            "SELECT p.text FROM yy_projections p JOIN yy_projection_dependencies d ON p.id=d.projection_id "
            "JOIN yy_reflection_details r ON p.id=r.projection_id WHERE d.source_id=? AND r.topic_key=?",
            (evidence_id, BV + "/media"),
        ).fetchone()[0]
        assert "补看片段是蓝色" in stored_note
        assert db.execute("SELECT count(*) FROM yy_bilibili_visits").fetchone()[0] == 1
        assert (
            db.execute(
                "SELECT count(*) FROM yy_speeches WHERE scope=?", (runtime.n5.scope,)
            ).fetchone()[0]
            == 0
        )

        path = tmp_path / "profile.json"
        profile = json.loads(path.read_text(encoding="utf-8"))

        async def restart(plugin, *, read_only):
            profile["n5_bilibili"]["read_only"] = read_only
            path.write_text(json.dumps(profile), encoding="utf-8")
            return await reopen(plugin, path)

        runtime, plugin = await restart(plugin, read_only=False)
        runtime, plugin = await restart(plugin, read_only=True)
        assert not await runtime.n5.run_next() and not posts
        runtime, plugin = await restart(plugin, read_only=False)
        calls = replies(message({"action": "comment", "text": TEXT}))
        assert await runtime.n5.run_next() and not posts
        assert "补看片段是蓝色" in json.dumps(calls[0]["messages"], ensure_ascii=False)
        runtime, plugin = await restart(plugin, read_only=True)
        assert (
            not await runtime.n5.run_next()
            and await runtime.send_next() is None
            and not posts
        )
        runtime, plugin = await restart(plugin, read_only=False)
        assert await runtime.n5.run_next() and posts == [TEXT] and len(reads) == 1
        runtime, plugin = await restart(plugin, read_only=False)
        assert (
            not await runtime.n5.run_next() and posts == [TEXT] and len(requests) == 8
        )
        db = runtime.repository.connection
        assert db.execute("SELECT count(*) FROM yy_tasks").fetchone()[0] == 1
        await runtime.evidence.tombstone(
            command_id="delete-dash-source",
            evidence_id=evidence_id,
            scope=runtime.n5.scope,
            expected_revision=1,
        )
        assert not db.execute("SELECT 1 FROM yy_temporal_media").fetchone()
        calls = replies(assistant("这段资料已失效。"))
        await plugin.ingress_event(onebot("dash-deleted", [], text=f"再看 B站 {BV}"))
        await drain(runtime)
        assert not any(
            tool["function"]["name"] == "inspect_media"
            for tool in calls[0].get("tools", ())
        )
        assert "补看片段是蓝色" not in json.dumps(
            calls[0]["messages"], ensure_ascii=False
        )
        await plugin.terminate()

    asyncio.run(run())


@pytest.mark.parametrize("ignore_range", (False, True))
def test_n5_dash_distinguishes_missing_audio_and_model(
    tmp_path, monkeypatch, clips, dash_fixture, ignore_range
):
    async def run():
        playurl, data = dash_fixture
        playurl["dash"]["audio"] = None
        _, posts, _ = install_sdk(monkeypatch, result="confirmed", dash=playurl)
        runtime, plugin = await open_visit(
            tmp_path, monkeypatch, {**clips.profile, "vision": None}, read_only=True
        )
        calls = scripted_http(monkeypatch, [])
        requested = []
        serve_ranges(monkeypatch, data, requested, ignore_range=ignore_range)
        assert await runtime.n5.run_next()
        stored = runtime.repository.connection.execute(
            "SELECT observations_json FROM yy_temporal_media"
        ).fetchone()[0]
        (observation,) = json.loads(stored).values()
        assert observation["status"] == (
            "media_unreadable" if ignore_range else "no_observation"
        )
        assert observation["modalities"]["frames"] == {
            "status": "unreadable" if ignore_range else "model_unavailable"
        }
        assert (
            observation["modalities"]["transcript"]
            == observation["modalities"]["audio"]
            == {"status": "no_track"}
        )
        assert len(requested) == (1 if ignore_range else 2) and not calls and not posts
        await plugin.terminate()

    asyncio.run(run())


def test_comment_challenge_or_malformed_success_is_never_submitted():
    assert comment_reply({"code": 0, "data": {"rpid": RPID, "need_captcha": 1}}) == (
        "unknown",
        None,
    )
    assert comment_reply({"code": 0, "data": {"rpid": RPID, "rpid_str": "5"}}) == (
        "unknown",
        None,
    )
    assert comment_reply({"code": "0", "data": {"rpid": RPID}}) == ("unknown", None)
    assert comment_reply({"code": -101}) == ("not_applied", None)


def test_n5_dash_connector_keeps_synthetic_dns_scoped_to_https_cdn():
    async def run():
        async with (
            bilibili_video.BilibiliDashConnector() as dash,
            bilibili_video.PublicImageConnector() as public,
        ):
            host = "fixture.bilivideo.com"
            synthetic = ip_address("198.18.0.12")
            assert dash._allow_address(host, 443, synthetic)
            assert not public._allow_address(host, 443, synthetic)
            assert not dash._allow_address("bilivideo.com.example", 443, synthetic)
            assert not dash._allow_address(host, 80, synthetic)
            assert not dash._allow_address(host, 443, ip_address("127.0.0.1"))

    asyncio.run(run())


def _track(lan, url):
    return {"lan": lan, "subtitle_url": url}


def _fake_video(tracks):
    class FakeVideo:
        async def get_subtitle(self, cid):
            return {"subtitles": tracks}

    return FakeVideo()


def _transcript_platform(tmp_path, tracks):
    platform = bilibili_video.BilibiliVideo(
        str(tmp_path / "cookie.json"), str(OWN_UID)
    )
    platform.video = lambda bvid: _fake_video(tracks)
    return platform


def test_n5_read_transcript_reads_whole_chinese_track(monkeypatch, tmp_path):
    cues = [
        {"from": 0.0, "to": 2.0, "content": "第一句"},
        {"from": 2.0, "to": 4.0, "content": "第二句"},
        {"from": 4.0, "to": 6.0, "content": "第三句"},
    ]

    async def fetch(url, *, limit):
        assert url == "https://aisubtitle.hdslb.com/bfs/track?auth=1"
        return url, "application/json", json.dumps({"body": cues}).encode()

    monkeypatch.setattr(bilibili_video, "fetch_web_resource", fetch)
    platform = _transcript_platform(
        tmp_path,
        [
            _track("ai-en", "//aisubtitle.hdslb.com/bfs/en"),
            _track("ai-zh", "//aisubtitle.hdslb.com/bfs/track?auth=1"),
        ],
    )
    result = asyncio.run(platform.read_transcript(BV, CID))
    assert result == {
        "status": "observed",
        "language": "ai-zh",
        "cues": 3,
        "covers_seconds": [0.0, 6.0],
        "text": "第一句\n第二句\n第三句",
        "truncated": False,
    }


def test_n5_read_transcript_without_chinese_track_returns_none(monkeypatch, tmp_path):
    platform = _transcript_platform(
        tmp_path,
        [_track("ai-en", "//aisubtitle.hdslb.com/bfs/en")],
    )
    assert asyncio.run(platform.read_transcript(BV, CID)) is None


def test_n5_read_transcript_denies_foreign_subtitle_host(monkeypatch, tmp_path):
    async def fetch(url, *, limit):
        raise AssertionError("must not fetch a foreign host")

    monkeypatch.setattr(bilibili_video, "fetch_web_resource", fetch)
    platform = _transcript_platform(
        tmp_path, [_track("ai-zh", "https://evil.example.com/track.json")]
    )
    with pytest.raises(StoreError, match="SUBTITLE_URL_DENIED"):
        asyncio.run(platform.read_transcript(BV, CID))


def test_n5_read_transcript_rejects_malformed_body(monkeypatch, tmp_path):
    async def fetch(url, *, limit):
        return url, "application/json", json.dumps({"body": "not-a-list"}).encode()

    monkeypatch.setattr(bilibili_video, "fetch_web_resource", fetch)
    platform = _transcript_platform(
        tmp_path, [_track("ai-zh", "//aisubtitle.hdslb.com/bfs/track")]
    )
    with pytest.raises(StoreError, match="INVALID_SUBTITLE_BODY"):
        asyncio.run(platform.read_transcript(BV, CID))


def test_n5_read_transcript_truncates_long_text(monkeypatch, tmp_path):
    cues = [
        {"from": float(n), "to": float(n + 1), "content": "字" * 3000}
        for n in range(3)
    ]

    async def fetch(url, *, limit):
        return url, "application/json", json.dumps({"body": cues}).encode()

    monkeypatch.setattr(bilibili_video, "fetch_web_resource", fetch)
    platform = _transcript_platform(
        tmp_path, [_track("ai-zh", "//aisubtitle.hdslb.com/bfs/long")]
    )
    result = asyncio.run(platform.read_transcript(BV, CID))
    assert result["truncated"] is True and len(result["text"]) == 8000


def test_n5_sampling_windows_spread_over_duration():
    from astrbot_plugin_yingying_core.platform_visit import sampling_windows

    assert [(w["start"], w["end"]) for w in sampling_windows(None)] == [(0.0, 20.0)]
    assert [(w["start"], w["end"]) for w in sampling_windows(0)] == [(0.0, 20.0)]
    assert [(w["start"], w["end"]) for w in sampling_windows(8.5)] == [(0.0, 8.5)]
    assert [(w["start"], w["end"]) for w in sampling_windows(100.0)] == [(0.0, 20.0)]
    assert [(w["start"], w["end"]) for w in sampling_windows(300.0)] == [
        (0.0, 20.0),
        (140.0, 160.0),
    ]
    assert [(w["start"], w["end"]) for w in sampling_windows(600.0)] == [
        (0.0, 20.0),
        (190.0, 210.0),
        (390.0, 410.0),
    ]
    assert [(w["start"], w["end"]) for w in sampling_windows(3744.64)] == [
        (0.0, 20.0),
        (1238.213, 1258.213),
        (2486.427, 2506.427),
    ]
    assert all(w["frame_count"] == 4 for w in sampling_windows(600.0))
