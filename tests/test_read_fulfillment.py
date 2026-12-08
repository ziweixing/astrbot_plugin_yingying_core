"""Run a narrow read promise through actual services, SDK and platform fixtures."""

import asyncio
import sqlite3
from uuid import uuid4

import pytest
from astrbot_plugin_yingying_core.adapters.bilibili_read import (
    BilibiliRead,
    VideoObservation,
    VideoTarget,
)
from astrbot_plugin_yingying_core.commitments import CommitmentSpec, FulfillmentProof
from astrbot_plugin_yingying_core.contracts import (
    EvidenceRef,
    RecipientRef,
    StrictContract,
)
from astrbot_plugin_yingying_core.delivery import SpeechRequest
from astrbot_plugin_yingying_core.policy import AccountBinding, ActionBudget, Capability
from astrbot_plugin_yingying_core.store import StoreError
from astrbot_plugin_yingying_core.tasks import TaskSpec
from test_model_invocation import invocation as invocation
from test_read_execution import Executor
from test_runtime_integration import ACTOR, SCOPE
from test_runtime_integration import configured as configured
from test_tasks import prepared


class Arguments(StrictContract):
    pass


@pytest.mark.parametrize(
    "case",
    [
        "valid",
        "truncated",
        "frames",
        "file",
        "wrong_account",
        "transaction",
        "conditional",
    ],
)
def test_read_success_requires_matching_actual_observation_proof(configured, case):
    async def run():
        runtime, _, _ = await prepared(configured)
        cap_id = "bilibili.read_subtitle.v1"
        runtime.policy.account_binding = lambda ref: AccountBinding(
            "bili", "yingying", "bilibili", "123", 1
        )
        runtime.policy.register_capability(
            Capability(
                cap_id,
                1,
                "yingying.bilibili_read",
                "read_subtitle",
                "read",
                ("bilibili",),
                ("read",),
                VideoTarget,
                Arguments,
                VideoObservation,
                "none",
                20000,
            )
        )
        target = VideoTarget(resource_id="BV1xx411c7mD")
        budget = ActionBudget(max_tokens=0, max_tool_steps=1, max_wall_ms=20000)
        grant = runtime.policy.issue_grant(
            command_id="bili-grant",
            principal="yingying",
            capability_id=cap_id,
            account_ref="bili",
            targets=[target.model_dump(mode="json")],
            actions=["read"],
            budget=budget,
        )
        deliverable = (
            "观看视频画面：" if case == "frames" else "阅读指定中文字幕："
        ) + target.resource_id
        declaration = "我答应" + deliverable
        if case == "conditional":
            declaration = "如果有空，" + declaration
        speech = runtime.delivery.enqueue(
            SpeechRequest(
                command_id="declaration",
                scope=SCOPE,
                cause_id="declaration",
                purpose="direct",
                text=declaration,
                expected_conversation_revision=1,
                expires_at=runtime.clock() + 30000,
            )
        )
        await runtime.send_next()
        promise = runtime.commitments.register(
            CommitmentSpec(
                command_id="promise",
                scope=SCOPE,
                recipient=RecipientRef(kind="person", id=ACTOR.key, scope=SCOPE),
                deliverable=deliverable,
                quote=declaration,
                source_speech_id=speech["id"],
                self_attributed=True,
            )
        )
        spec = TaskSpec(
            task_id=str(uuid4()),
            origin="commitment",
            origin_id=promise["id"],
            origin_revision=1,
            scope=SCOPE,
            goal=deliverable,
            capability_id=cap_id,
            account_ref="bili",
            target=target.model_dump(mode="json"),
            arguments={},
            allowed_actions=("read",),
            action="read",
            grant_id=grant["id"],
            grant_version=1,
            budget=budget,
            deadline_at=runtime.clock() + 15000,
            stop_conditions=("login_required", "rate_limited", "target_mismatch"),
        )

        class Video:
            async def get_info(self):
                return {"bvid": target.resource_id, "cid": 1, "title": "建筑字幕"}

            async def get_subtitle(self, cid):
                return {
                    "subtitles": [
                        {
                            "lan": "zh-CN",
                            "subtitle_url": "https://aisubtitle.hdslb.com/fixture",
                        }
                    ]
                }

        async def fetch(*args, **kwargs):
            return {"body": [{"content": "建筑的字幕文字"}]}

        reader = BilibiliRead(
            video_factory=lambda bvid: Video(),
            fetch_json=fetch,
            account_reader=lambda: "123",
            expected_uid="123",
            max_characters=2 if case == "truncated" else 4000,
        )

        class SiteExecutor(Executor):
            async def submit(self, spec, dispatch_id):
                observation = await reader.read(target)
                receipt = await super().submit(spec, dispatch_id)
                self.events = [
                    self.event(
                        spec,
                        1,
                        "succeeded",
                        account_identity="123",
                        result=observation.model_dump(mode="json"),
                    )
                ]
                return receipt

        executor = SiteExecutor()
        runtime.execution.bind(
            capability_id=cap_id, executor_id="bili-fixture", executor=executor
        )
        runtime.tasks.create(command_id="create-task", spec=spec)
        await runtime.submit_task(spec.task_id)
        await runtime.poll_task(spec.task_id)
        db = runtime.repository.connection
        # Task completion alone must not settle the promise.
        assert (
            db.execute(
                "SELECT state FROM yy_commitments WHERE id=?", (promise["id"],)
            ).fetchone()[0]
            == "active"
        )
        evidence = db.execute(
            "SELECT e.id,e.revision FROM yy_task_candidates c JOIN yy_evidence e ON e.id=c.evidence_id WHERE c.task_id=?",
            (spec.task_id,),
        ).fetchone()
        proof = FulfillmentProof(
            commitment_id=promise["id"],
            proof_kind="file_delivery" if case == "file" else "read_observation",
            evidence_refs=(
                EvidenceRef(id=evidence["id"], revision=evidence["revision"]),
            ),
            target=target.model_dump(mode="json"),
            account_ref="other" if case == "wrong_account" else "bili",
            deliverable_ref=spec.task_id,
            verifier_version="read_observation.subtitle.v1",
        )
        if case in {"truncated", "frames", "file", "wrong_account", "conditional"}:
            with pytest.raises(StoreError):
                runtime.commitments.submit_proof(
                    command_id="proof", scope=SCOPE, expected_revision=2, proof=proof
                )
            assert (
                db.execute(
                    "SELECT state FROM yy_commitments WHERE id=?", (promise["id"],)
                ).fetchone()[0]
                == "active"
            )
        else:
            if case == "transaction":
                db.execute(
                    "CREATE TEMP TRIGGER reject_fulfilled BEFORE UPDATE ON main.yy_commitments WHEN NEW.state='fulfilled' BEGIN SELECT RAISE(ABORT,'fixture proof rollback'); END"
                )
                with pytest.raises(sqlite3.IntegrityError):
                    runtime.commitments.submit_proof(
                        command_id="proof",
                        scope=SCOPE,
                        expected_revision=2,
                        proof=proof,
                    )
                assert (
                    db.execute("SELECT count(*) FROM yy_commitment_proofs").fetchone()[
                        0
                    ]
                    == 0
                )
                db.execute("DROP TRIGGER reject_fulfilled")
            result = runtime.commitments.submit_proof(
                command_id="proof", scope=SCOPE, expected_revision=2, proof=proof
            )
            assert result["state"] == "fulfilled"
            runtime.commitments.submit_proof(
                command_id="proof", scope=SCOPE, expected_revision=2, proof=proof
            )
            assert (
                db.execute("SELECT count(*) FROM yy_commitment_proofs").fetchone()[0]
                == 1
            )
        assert not configured.provider.requests
        assert len(executor.submissions) == 1 and len(configured.platform.sent) == 1
        await runtime.close()

    asyncio.run(run())
