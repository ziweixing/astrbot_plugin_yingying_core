"""Bound user-requested Bilibili tasks and scoped results."""

import json
from dataclasses import dataclass
from uuid import NAMESPACE_URL, uuid5

from .adapters.bilibili_read import VideoObservation, VideoTarget
from .contracts import Actor, EvidenceRef, ScopeKey, StrictContract
from .delivery import SpeechRequest
from .m6_commands import format_observation, parse_command
from .policy import AccountBinding, ActionBudget, Capability
from .store import StoreError
from .tasks import TaskSpec


STATE_LABELS = {
    "ready": "待执行",
    "running": "读取中",
    "verifying": "核验中",
    "cancelling": "取消中",
    "cancelled": "已取消",
    "failed": "读取失败或账号未核验",
    "expired": "已过期",
    "uncertain": "结果不明",
    "succeeded": "已完成，结果当前不可用",
}


@dataclass(frozen=True)
class TaskResultReply:
    text: str
    evidence_refs: tuple[EvidenceRef, ...]


class EmptyArguments(StrictContract):
    pass


class UserReadTasks:
    capability = "bilibili.subtitle.v1"

    def __init__(self, runtime, binding):
        self.runtime, self.binding = runtime, binding
        self.repository, self.clock = runtime.repository, runtime.clock
        self.budget = ActionBudget(max_tokens=0, max_tool_steps=1, max_wall_ms=20000)
        self.grant = None

    def start(self):
        policy = self.runtime.policy
        policy.handler_enabled = lambda plugin, handler, version: (
            (plugin, handler, version) == ("yingying", "subtitle", 1)
        )
        policy.account_binding = lambda ref: (
            AccountBinding("bilibili", "yingying", "bilibili", self.binding.uid, 1)
            if ref == "bilibili"
            else None
        )
        policy.register_capability(
            Capability(
                self.capability,
                1,
                "yingying",
                "subtitle",
                "read",
                ("bilibili",),
                ("read",),
                VideoTarget,
                EmptyArguments,
                VideoObservation,
                "none",
                20000,
            )
        )
        self.grant = policy.issue_grant(
            command_id="host:m6:subtitle:" + self.binding.uid,
            principal="yingying",
            capability_id=self.capability,
            account_ref="bilibili",
            targets=[
                {
                    "site": "bilibili",
                    "resource_type": "video",
                    "resource_id": "*",
                    "page": 0,
                }
            ],
            actions=["read"],
            budget=self.budget,
        )
        self.runtime.execution.bind(
            capability_id=self.capability,
            executor_id="subtitle-local-v1",
            executor=self.binding.executor,
        )
        # In-memory local runs cannot be reconciled after a process restart.
        with self.repository.transaction() as conn:
            conn.execute(
                "UPDATE yy_tasks SET state='uncertain',revision=revision+1,updated_at=? WHERE origin='user_request' AND state IN ('running','verifying','cancelling')",
                (self.clock(),),
            )
        # Complete a source row left between its durable insertion and task creation.
        for orphan in self.repository.connection.execute(
            "SELECT * FROM yy_user_task_requests WHERE state='ready' AND active_task_id IS NULL"
        ).fetchall():
            source = self.runtime.evidence.get(
                orphan["source_evidence_id"], scope=orphan["scope"]
            )
            if source is None or orphan["created_at"] + 20000 <= self.clock():
                with self.repository.transaction() as conn:
                    conn.execute(
                        "UPDATE yy_user_task_requests SET state='cancelled',revision=revision+1,updated_at=? WHERE id=? AND state='ready'",
                        (self.clock(), orphan["id"]),
                    )
                continue
            try:
                self._record(
                    source,
                    Actor.model_validate_json(source["actor_json"]),
                    orphan["target_bvid"],
                )
            except (StoreError, ValueError):
                continue

    def _record(self, source, actor, bvid):
        scope, now = source["scope"], self.clock()
        rid = str(uuid5(NAMESPACE_URL, "yingying:m6-request:" + source["id"]))
        task_id = str(uuid5(NAMESPACE_URL, "yingying:m6-task:" + source["id"]))
        with self.repository.transaction() as conn:
            previous = conn.execute(
                "SELECT id FROM yy_user_task_requests WHERE source_evidence_id=?",
                (source["id"],),
            ).fetchone()
            if previous is None:
                if conn.execute(
                    "SELECT 1 FROM yy_user_task_requests r JOIN yy_tasks t ON t.id=r.active_task_id WHERE r.requester_id=? AND r.state='active' AND t.state IN ('ready','running','verifying','cancelling')",
                    (actor.key,),
                ).fetchone():
                    raise StoreError("USER_TASK_BUSY")
                conn.execute(
                    "INSERT INTO yy_user_task_requests VALUES(?,1,?,?,?,?,?,'ready',NULL,0,?,?)",
                    (
                        rid,
                        scope,
                        actor.key,
                        actor.account_id,
                        source["id"],
                        bvid,
                        now,
                        now,
                    ),
                )
        row = self.repository.connection.execute(
            "SELECT * FROM yy_user_task_requests WHERE id=?", (rid,)
        ).fetchone()
        if row["active_task_id"]:
            return row["active_task_id"]
        spec = TaskSpec(
            task_id=task_id,
            origin="user_request",
            origin_id=rid,
            origin_revision=row["revision"],
            scope=scope,
            goal="读取B站首P字幕",
            capability_id=self.capability,
            account_ref="bilibili",
            target=VideoTarget(resource_id=bvid).model_dump(mode="json"),
            arguments={},
            allowed_actions=("read",),
            action="read",
            grant_id=self.grant["id"],
            grant_version=self.grant["revision"],
            budget=self.budget,
            deadline_at=row["created_at"] + 20000,
            stop_conditions=("login_required", "rate_limited", "target_mismatch"),
            evidence_refs=(EvidenceRef(id=source["id"], revision=source["revision"]),),
        )
        result = self.runtime.tasks.create(
            command_id="m6-task:" + source["id"], spec=spec
        )
        if result["state"] != "ready":
            raise StoreError("M6_AUTHORIZATION_UNAVAILABLE")
        return task_id

    def _result(self, row):
        if (
            row["state"] != "succeeded"
            or row["source_invalidated"]
            or row["request_state"] != "active"
        ):
            return None
        if (
            self.runtime.policy.authorize(
                TaskSpec.model_validate_json(row["spec_json"]).action_request()
            )["decision"]
            != "allow"
        ):
            return None
        ev = self.repository.connection.execute(
            "SELECT e.* FROM yy_task_steps s JOIN yy_evidence e ON e.id=s.result_ref AND e.status='active' WHERE s.task_id=? AND e.scope=?",
            (row["id"], row["scope"]),
        ).fetchone()
        if ev is None:
            return None
        data = json.loads(
            self.runtime.payloads.read(ev["payload_ref"], scope=row["scope"])
        )
        return format_observation(
            row["id"],
            VideoObservation.model_validate_json(
                json.dumps(data["result"], ensure_ascii=False)
            ),
        )

    def process(self, source, text):
        cmd = parse_command(text)
        if cmd is None:
            return None
        actor = Actor.model_validate_json(source["actor_json"])
        if actor.kind != "member":
            raise StoreError("SCOPE_DENIED")
        scope = source["scope"]
        if cmd.action == "invalid_read":
            return "请提供准确的 BV 编号或 B 站首P链接，这次没有执行。"
        if cmd.action == "read":
            parsed = ScopeKey.parse(scope)
            if parsed.conversation_type == "group" and "_" in parsed.conversation_id:
                return "当前群的原生结果路由不可用，这次没有受理任务。"
            if not self.binding.available():
                return "字幕工具或账号配置不可用，这次没有执行。"
            try:
                task_id = self._record(source, actor, cmd.value)
            except StoreError as error:
                if error.code == "USER_TASK_BUSY":
                    return "你已有一个进行中的任务，请先查询或取消。"
                return "字幕任务没有成功受理，请检查账号及授权配置。"
            self.runtime.wakeup.set()
            return f"已受理字幕任务 {task_id}，完成后发回当前会话。"
        conn = self.repository.connection
        sql = "SELECT t.*,r.state AS request_state,r.source_evidence_id FROM yy_user_task_requests r JOIN yy_tasks t ON t.id=r.active_task_id WHERE r.scope=? AND r.requester_id=? AND r.state!='redacted'"
        if cmd.action == "list":
            rows = conn.execute(
                sql
                + " ORDER BY CASE WHEN r.state='active' AND t.state IN ('ready','running','verifying','cancelling','uncertain') THEN 0 ELSE 1 END,t.created_at DESC,t.id LIMIT 11 OFFSET ?",
                (scope, actor.key, (cmd.page - 1) * 10),
            ).fetchall()
            if not rows:
                return "这一页没有你的任务。"
            reply = "你的任务：\n" + "\n".join(
                f"{r['id']} {'已取消或请求取消' if r['request_state'] == 'cancelled' else STATE_LABELS.get(r['state'], r['state'])}"
                for r in rows[:10]
            )
            return reply + (
                f"\n还有更多，请发送：我的任务 第{cmd.page + 1}页"
                if len(rows) > 10
                else ""
            )
        rows = conn.execute(
            sql + " AND t.id LIKE ?", (scope, actor.key, cmd.value + "%")
        ).fetchall()
        if len(rows) != 1:
            return "没有找到唯一任务，请提供准确编号。"
        row = rows[0]
        if cmd.action == "query":
            result = self._result(row)
            if result:
                refs = conn.execute(
                    "SELECT e.id,e.revision FROM yy_evidence e WHERE e.scope=? AND e.status='active' AND (e.id=? OR e.id=(SELECT result_ref FROM yy_task_steps WHERE task_id=? AND step_no=0))",
                    (scope, row["source_evidence_id"], row["id"]),
                ).fetchall()
                if len(refs) != 2:
                    raise StoreError("M6_RESULT_REVOKED")
                return TaskResultReply(
                    result,
                    tuple(
                        EvidenceRef(id=ref["id"], revision=ref["revision"])
                        for ref in refs
                    ),
                )
            if row["request_state"] == "cancelled":
                return f"任务 {row['id']} 已取消或已请求取消；已提交的消息无法撤回。"
            return f"任务 {row['id']} 状态：{STATE_LABELS.get(row['state'], row['state'])}。结果不明不会自动重读。"
        if cmd.action == "cancel":
            if (
                row["state"] in ("cancelled", "expired", "failed")
                or row["request_state"] == "cancelled"
            ):
                return f"任务 {row['id']} 已结束或已请求取消。"
            with self.repository.transaction() as db:
                db.execute(
                    "UPDATE yy_user_task_requests SET state='cancelled',revision=revision+1,updated_at=? WHERE id=?",
                    (self.clock(), row["origin_id"]),
                )
                db.execute(
                    "UPDATE yy_tasks SET state=CASE WHEN state='ready' THEN 'cancelled' WHEN state IN ('running','verifying') THEN 'uncertain' ELSE state END,cancel_requested_at=?,revision=revision+1,updated_at=? WHERE id=?",
                    (self.clock(), self.clock(), row["id"]),
                )
                db.execute(
                    "UPDATE yy_outbox SET state='dead',revision=revision+1,updated_at=? WHERE kind='task_dispatch' AND payload_ref=? AND state='prepared'",
                    (self.clock(), row["id"]),
                )
                db.execute(
                    "UPDATE yy_outbox SET state='dead',revision=revision+1,updated_at=? WHERE kind='speech' AND state='prepared' AND payload_ref IN (SELECT speech_id FROM yy_user_task_delivery WHERE task_id=?)",
                    (self.clock(), row["id"]),
                )
            return "已请求取消；正在进行的读取可能尚未停止，已提交发送的消息无法撤回。"
        return None

    def publish(self, task_id):
        conn = self.repository.connection
        row = conn.execute(
            "SELECT t.*,r.state AS request_state,r.recipient_external_id,r.source_evidence_id FROM yy_tasks t JOIN yy_user_task_requests r ON r.id=t.origin_id WHERE t.id=? AND t.origin='user_request'",
            (task_id,),
        ).fetchone()
        if not row or not self.runtime.release_profile.allows_scope(row["scope"]):
            return
        text = self._result(row)
        if (
            text is None
            and row["request_state"] == "active"
            and row["state"] in ("failed", "uncertain", "expired")
        ):
            text = f"任务 {task_id} 未能完成，账号未核验、读取失败或结果不明；没有自动重试，可查询任务。"
        if text is None:
            return
        refs = conn.execute(
            "SELECT e.id,e.revision FROM yy_evidence e WHERE e.status='active' AND e.scope=? AND (e.id=? OR e.id=(SELECT result_ref FROM yy_task_steps WHERE task_id=? AND step_no=0))",
            (row["scope"], row["source_evidence_id"], task_id),
        ).fetchall()
        if len(refs) < (2 if row["state"] == "succeeded" else 1):
            return
        speech = self.runtime.delivery.enqueue(
            SpeechRequest(
                command_id="m6-result:" + task_id,
                scope=row["scope"],
                cause_id="m6-result:" + task_id,
                purpose="service_notification",
                text=text,
                expected_conversation_revision=0,
                expires_at=self.clock() + 300000,
                evidence_refs=tuple(
                    EvidenceRef(id=x["id"], revision=x["revision"]) for x in refs
                ),
            )
        )
        with self.repository.transaction() as db:
            db.execute(
                "INSERT OR IGNORE INTO yy_user_task_delivery VALUES(?,?,?,?)",
                (task_id, speech["id"], row["scope"], row["recipient_external_id"]),
            )
        self.runtime.release_speeches.add(speech["id"])
        self.runtime.wakeup.set()

    def validate_notice(self, speech_id, scope):
        row = self.repository.connection.execute(
            "SELECT t.*,r.state AS request_state FROM yy_user_task_delivery d JOIN yy_tasks t ON t.id=d.task_id JOIN yy_user_task_requests r ON r.id=t.origin_id JOIN yy_evidence e ON e.id=r.source_evidence_id AND e.status='active' WHERE d.speech_id=? AND d.scope=? AND t.scope=d.scope AND r.scope=d.scope AND t.state IN ('succeeded','failed','uncertain','expired') AND t.source_invalidated=0 AND t.cancel_requested_at IS NULL AND r.state='active'",
            (speech_id, scope),
        ).fetchone()
        if (
            not row
            or self.runtime.policy.authorize(
                TaskSpec.model_validate_json(row["spec_json"]).action_request()
            )["decision"]
            != "allow"
        ):
            raise StoreError("M6_RESULT_REVOKED")
        return row

    def validate_query_result(self, speech_id, scope):
        """Revalidate direct replies linked to persisted user-task result evidence."""
        conn = self.repository.connection
        dependencies = conn.execute(
            "SELECT DISTINCT t.id FROM yy_evidence_links sl JOIN yy_evidence_links tl ON tl.evidence_id=sl.evidence_id AND tl.owner_kind='task' AND tl.relation='result' JOIN yy_tasks t ON t.id=tl.owner_id AND t.origin='user_request' WHERE sl.owner_kind='speech' AND sl.owner_id=? AND sl.relation='source' AND t.scope=?",
            (speech_id, scope),
        ).fetchall()
        if dependencies and (
            not self.runtime.release_profile
            or not self.runtime.release_profile.m6_enabled
        ):
            raise StoreError("M6_RESULT_REVOKED")
        for dependency in dependencies:
            row = conn.execute(
                "SELECT t.* FROM yy_tasks t JOIN yy_user_task_requests r ON r.id=t.origin_id AND r.active_task_id=t.id JOIN yy_evidence source ON source.id=r.source_evidence_id AND source.scope=t.scope AND source.status='active' JOIN yy_task_steps step ON step.task_id=t.id AND step.step_no=0 JOIN yy_evidence result ON result.id=step.result_ref AND result.scope=t.scope AND result.status='active' JOIN yy_evidence_links sl1 ON sl1.owner_kind='speech' AND sl1.owner_id=? AND sl1.evidence_id=source.id AND sl1.relation='source' JOIN yy_evidence_links sl2 ON sl2.owner_kind='speech' AND sl2.owner_id=? AND sl2.evidence_id=result.id AND sl2.relation='source' JOIN yy_speeches speech ON speech.id=? AND speech.scope=t.scope JOIN yy_jobs job ON job.scope=speech.scope AND job.dedup_key=speech.cause_id JOIN yy_evidence query ON query.id=job.payload_ref AND query.scope=t.scope AND query.status='active' AND query.actor_id=r.requester_id WHERE t.id=? AND t.scope=? AND t.origin='user_request' AND t.state='succeeded' AND t.source_invalidated=0 AND t.cancel_requested_at IS NULL AND r.state='active'",
                (speech_id, speech_id, speech_id, dependency["id"], scope),
            ).fetchone()
            if (
                row is None
                or self.runtime.policy.authorize(
                    TaskSpec.model_validate_json(row["spec_json"]).action_request()
                )["decision"]
                != "allow"
            ):
                raise StoreError("M6_RESULT_REVOKED")
