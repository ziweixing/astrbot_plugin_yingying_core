"""M6 independent user-request task origin and upgrade tests, offline only."""

import asyncio
import shutil
from pathlib import Path
from uuid import uuid4

import pytest
from astrbot_plugin_yingying_core.contracts import EvidenceRef
from astrbot_plugin_yingying_core.store import Repository, StoreError
from test_model_invocation import invocation as invocation
from test_runtime_integration import SCOPE
from test_runtime_integration import configured as configured
from test_tasks import prepared


def test_upgrade_preserves_existing_task_child_and_foreign_keys(tmp_path):
    source = Path(__file__).parents[1] / "migrations"
    old = tmp_path / "old"
    old.mkdir()
    for file in source.glob("*.sql"):
        if int(file.name[:3]) <= 26:
            shutil.copy(file, old / file.name)
    repo = Repository(tmp_path / "old.db")
    repo.migrate(now_ms=1, directory=old)
    db = repo.connection
    db.execute(
        "INSERT INTO yy_tasks(id,revision,created_at,updated_at,origin,origin_id,scope,goal,spec_json,spec_digest,state,priority,deadline_at) VALUES('t',1,1,1,'desire','d','fixture/bot/group/a','g','{}','h','ready',1,100)"
    )
    db.execute("INSERT INTO yy_task_steps VALUES('t',0,'fixture','prepared',NULL,NULL)")
    repo.migrate(now_ms=2)
    repo.migrate(now_ms=3)
    assert (
        db.execute("SELECT origin FROM yy_tasks WHERE id='t'").fetchone()[0] == "desire"
    )
    assert db.execute("SELECT task_id FROM yy_task_steps").fetchone()[0] == "t"
    assert not db.execute("PRAGMA foreign_key_check").fetchall()
    assert db.execute("PRAGMA integrity_check").fetchone()[0] == "ok"
    assert db.execute("PRAGMA foreign_keys").fetchone()[0] == 1
    repo.close()


def test_user_request_origin_binds_source_and_target(configured):
    async def run():
        runtime, spec, ref = await prepared(configured)
        try:
            db = runtime.repository.connection
            request_id = str(uuid4())
            now = runtime.clock()
            db.execute(
                "INSERT INTO yy_user_task_requests VALUES(?,1,?,?,?,?,'target','ready',NULL,0,?,?)",
                (request_id, SCOPE, "requester", "external", ref.id, now, now),
            )
            requested = spec.model_copy(
                update={
                    "task_id": str(uuid4()),
                    "origin": "user_request",
                    "origin_id": request_id,
                    "origin_revision": 1,
                    "evidence_refs": (EvidenceRef(id=ref.id, revision=1),),
                }
            )
            wrong = requested.model_copy(
                update={"target": {"site": "fixture", "resource_id": "other"}}
            )
            with pytest.raises(StoreError, match="USER_REQUEST_MISMATCH"):
                runtime.tasks.create(command_id="wrong", spec=wrong)
            assert (
                runtime.tasks.create(command_id="user-task", spec=requested)["state"]
                == "ready"
            )
            assert (
                db.execute(
                    "SELECT origin FROM yy_tasks WHERE id=?", (requested.task_id,)
                ).fetchone()[0]
                == "user_request"
            )
            await runtime.evidence.tombstone(
                command_id="delete-user-source",
                scope=SCOPE,
                evidence_id=ref.id,
                expected_revision=1,
            )
            assert (
                db.execute(
                    "SELECT state FROM yy_user_task_requests WHERE id=?", (request_id,)
                ).fetchone()[0]
                == "redacted"
            )
            assert (
                db.execute(
                    "SELECT state FROM yy_tasks WHERE id=?", (requested.task_id,)
                ).fetchone()[0]
                == "cancelled"
            )
        finally:
            await runtime.close()

    asyncio.run(run())


def test_narrow_video_class_grant_and_local_executor(configured):
    async def run():
        from astrbot_plugin_yingying_core.adapters.bilibili_read import (
            VideoObservation,
            VideoTarget,
        )
        from astrbot_plugin_yingying_core.adapters.subtitle_executor import (
            SubtitleExecutor,
        )
        from astrbot_plugin_yingying_core.contracts import StrictContract
        from astrbot_plugin_yingying_core.policy import (
            AccountBinding,
            ActionBudget,
            Capability,
        )

        class Empty(StrictContract):
            pass

        runtime, previous, ref = await prepared(configured)
        try:
            policy = runtime.policy
            policy.register_capability(
                Capability(
                    "bilibili.subtitle.v1",
                    1,
                    "plugin",
                    "subtitle",
                    "read",
                    ("fixture",),
                    ("read",),
                    VideoTarget,
                    Empty,
                    VideoObservation,
                    "none",
                    20000,
                )
            )
            policy.account_binding = lambda ref: AccountBinding(
                "account", "yingying", "fixture", "123", 1
            )
            budget = ActionBudget(max_tokens=0, max_tool_steps=1, max_wall_ms=20000)
            grant = policy.issue_grant(
                command_id="video-grant",
                principal="yingying",
                capability_id="bilibili.subtitle.v1",
                account_ref="account",
                targets=[
                    {
                        "site": "bilibili",
                        "resource_type": "video",
                        "resource_id": "*",
                        "page": 0,
                    }
                ],
                actions=["read"],
                budget=budget,
            )
            db = runtime.repository.connection
            request_id, task_id, now = str(uuid4()), str(uuid4()), runtime.clock()
            db.execute(
                "INSERT INTO yy_user_task_requests VALUES(?,1,?,?,?,?,'BV1GJ411x7h7','ready',NULL,0,?,?)",
                (request_id, SCOPE, "requester", "external", ref.id, now, now),
            )
            spec = previous.model_copy(
                update={
                    "task_id": task_id,
                    "origin": "user_request",
                    "origin_id": request_id,
                    "origin_revision": 1,
                    "target": VideoTarget(resource_id="BV1GJ411x7h7").model_dump(
                        mode="json"
                    ),
                    "arguments": {},
                    "capability_id": "bilibili.subtitle.v1",
                    "grant_id": grant["id"],
                    "budget": budget,
                    "evidence_refs": (ref,),
                }
            )
            assert policy.authorize(spec.action_request())["decision"] == "allow"
            assert (
                policy.authorize(
                    spec.model_copy(
                        update={"target": {**spec.target, "page": 1}}
                    ).action_request()
                )["decision"]
                == "deny"
            )

            class Reader:
                async def read(self, target):
                    return VideoObservation(
                        bvid=target.resource_id,
                        cid=1,
                        title="示例",
                        sources=("video_metadata",),
                        text="示例",
                        text_digest="0" * 64,
                        truncated=False,
                        coverage="metadata_only",
                    )

            async def verify():
                return "123"

            executor = SubtitleExecutor(Reader(), verify, "123")
            runtime.execution.bind(
                capability_id="bilibili.subtitle.v1",
                executor_id="subtitle-local-v1",
                executor=executor,
            )
            assert (
                runtime.tasks.create(command_id="create-user", spec=spec)["state"]
                == "ready"
            )
            await runtime.submit_task(task_id)
            assert (await runtime.poll_task(task_id))["state"] == "succeeded"
            assert (
                db.execute(
                    "SELECT count(*) FROM yy_task_candidates WHERE task_id=?",
                    (task_id,),
                ).fetchone()[0]
                == 1
            )
        finally:
            await runtime.close()

    asyncio.run(run())


def test_host_identity_verification_and_cookie_rotation_are_offline(
    tmp_path, monkeypatch
):
    import json
    import sys
    from types import SimpleNamespace
    from astrbot_plugin_yingying_core.adapters.host_subtitles import HostSubtitleBinding

    async def run():
        cookie = tmp_path / "fixture.json"
        cookie.write_text(
            json.dumps(
                {"bilibili_cookie": {"sessdata": "test-only", "bili_jct": "fixture"}}
            ),
            encoding="utf-8",
        )

        class Credential:
            def __init__(self, **kwargs):
                self.kwargs = kwargs

        async def self_info(credential):
            return {"mid": 123, "isLogin": True}

        monkeypatch.setitem(
            sys.modules,
            "bilibili_api",
            SimpleNamespace(
                Credential=Credential, user=SimpleNamespace(get_self_info=self_info)
            ),
        )
        host = HostSubtitleBinding(str(cookie), "123")
        assert host.account() is None
        assert await host.verify() == "123" and host.account() == "123"
        cookie.write_text(
            json.dumps({"bilibili_cookie": {"sessdata": "rotated"}}), encoding="utf-8"
        )
        assert host.account() is None

    asyncio.run(run())
