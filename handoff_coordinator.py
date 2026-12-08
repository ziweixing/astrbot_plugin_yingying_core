"""Decide and resume a definitely unsent reply through the normal scheduler."""

import json
import re
from datetime import datetime

from aiohttp import ClientError

from .contracts import ContextPacket, EvidenceRef, ModelRequest
from .model_gateway import DECISION_PROFILE
from .store import StoreError


JOB_KIND = "channel_handoff"
GROUP_RECENT_MS = 5 * 60_000


class HandoffCoordinator:
    def __init__(self, runtime):
        self.runtime = runtime

    def offer(self, claim):
        rt = self.runtime
        if not rt.channel_handoff or claim["purpose"] != "direct" or claim.get("channel_handoff"):
            return
        conn = rt.repository.connection
        speech = conn.execute(
            "SELECT expires_at FROM yy_speeches WHERE id=?", (claim["speech_id"],),
        ).fetchone()
        now = rt.clock()
        if speech is None or speech["expires_at"] <= now:
            return
        key = f"channel-handoff:{claim['speech_id']}"
        rt.scheduler.offer(
            command_id=f"{key}:{claim['attempt_id']}", scope=claim["scope"], kind=JOB_KIND,
            dedup_key=key, payload_ref=claim["speech_id"], priority=35,
            due_at=now, expires_at=speech["expires_at"],
        )
        rt.wakeup.wake_background()

    def recover_missing_jobs(self):
        rt = self.runtime
        if rt.channel_handoff is None:
            return
        # A process may exit after writing the receipt, before offering the job.
        rows = rt.repository.connection.execute(
            "SELECT s.id AS speech_id,s.scope,s.purpose,"
            "(SELECT a.id FROM yy_delivery_attempts a WHERE a.speech_id=s.id "
            "ORDER BY a.attempt_no DESC LIMIT 1) AS attempt_id "
            "FROM yy_speeches s WHERE s.purpose='direct' AND s.state='failed' AND s.expires_at>? "
            "AND NOT EXISTS (SELECT 1 FROM yy_channel_handoffs h WHERE h.speech_id=s.id) "
            "AND NOT EXISTS (SELECT 1 FROM yy_jobs j WHERE j.kind=? AND j.scope=s.scope "
            "AND j.dedup_key='channel-handoff:' || s.id)",
            (rt.clock(), JOB_KIND),
        ).fetchall()
        for row in rows:
            if row["attempt_id"] and rt.channel_handoff.origin_status(row["speech_id"])["state"] == "not_applied":
                self.offer(dict(row))

    async def run_next(self):
        rt = self.runtime
        if rt.channel_handoff is None:
            return False
        job = rt.scheduler.claim(rt.owner, kinds=(JOB_KIND,), ttl_ms=45_000)
        if job is None:
            return False
        try:
            reason = await self._choose(job)
        except StoreError as error:
            rt.scheduler.end(job, state="failed", reason=error.code)
        except (TimeoutError, ClientError, ValueError):
            rt.scheduler.end(job, state="failed", reason="HANDOFF_DECISION_UNAVAILABLE")
        else:
            rt.scheduler.end(job, state="completed", reason=reason)
        return True

    async def _choose(self, job):
        rt = self.runtime
        conn = rt.repository.connection
        if not rt.release_profile.allows_scope(job["scope"]):
            return "HANDOFF_ORIGIN_SCOPE_REVOKED"
        speech_id = job["payload_ref"]
        source = conn.execute(
            "SELECT e.id,e.revision FROM yy_speeches s "
            "JOIN yy_jobs j ON j.scope=s.scope AND j.dedup_key=s.cause_id AND j.kind='ingress' "
            "JOIN yy_evidence e ON e.id=j.payload_ref AND e.scope=s.scope "
            "WHERE s.id=? AND e.status='active'", (speech_id,),
        ).fetchone()
        if source is None:
            return "HANDOFF_ORIGIN_STALE"
        ref = EvidenceRef(id=source["id"], revision=source["revision"])
        candidates = rt.channel_handoff.candidates(speech_id, ref)
        if not candidates:
            return "HANDOFF_NO_ELIGIBLE_ROUTE"
        private = next((item for item in candidates if item.kind == "private"), None)
        if private is not None:
            rt.channel_handoff.enqueue(speech_id, ref, private)
            return "HANDOFF_PRIVATE_QUEUED"

        origin = conn.execute(
            "SELECT p.text FROM yy_evidence e JOIN yy_payloads p ON p.id=e.payload_ref "
            "WHERE e.id=? AND e.visibility IN ('scope','public') AND p.status='active'", (ref.id,),
        ).fetchone()
        for scope in dict.fromkeys(item.scope for item in candidates):
            if rt.delivery.attention.reason(scope, "proactive") is not None:
                continue
            group = [item for item in candidates if item.scope == scope]
            reply = next((item for item in group if item.kind == "group_reply"), None)
            reminder = next((item for item in group if item.kind == "group_reminder"), None)
            if reply is None:
                continue
            materials = tuple(
                item for item in rt.channel_handoff.group_materials(reply, limit=12)
                if self._recent(item["ref"])
            )
            # The source conversation only participates in this local comparison.
            # The model receives the destination group's own words exclusively.
            public_match = bool(origin and any(self._topic_overlap(origin[0], item["text"]) for item in materials))
            may_remind = bool(reminder and self._recent(reminder.member_evidence))
            if not materials or not (public_match or may_remind):
                continue
            action, text = await self._group_decision(job, reply, materials, public_match, may_remind, reminder)
            if action == "reply" and public_match:
                rt.channel_handoff.enqueue(speech_id, ref, reply, text=text, evidence_refs=tuple(item["ref"] for item in materials))
                return "HANDOFF_GROUP_REPLY_QUEUED"
            if action == "reminder" and may_remind:
                rt.channel_handoff.enqueue(speech_id, ref, reminder)
                return "HANDOFF_GROUP_REMINDER_QUEUED"
            return "HANDOFF_GROUP_STAYED_SILENT"
        return "HANDOFF_NO_RELEVANT_GROUP"

    def _recent(self, ref):
        rt = self.runtime
        row = rt.repository.connection.execute(
            "SELECT occurred_at FROM yy_evidence WHERE id=? AND revision=? AND status='active'",
            (ref.id, ref.revision),
        ).fetchone()
        return row is not None and rt.clock() - GROUP_RECENT_MS <= row[0] <= rt.clock()

    @staticmethod
    def _topic_overlap(left, right):
        source = left.casefold()[:2000]
        destination = right.casefold()[:2000]
        terms = re.findall(r"[a-z0-9_]{8,}", destination)
        if any(term in source for term in terms):
            return True
        phrases = re.findall(r"[\u3400-\u9fff]{6,}", destination)
        return any(
            phrase[index:index + 6] in source
            for phrase in phrases for index in range(len(phrase) - 5)
        )

    async def _group_decision(self, job, candidate, materials, public_match, may_remind, reminder):
        rt = self.runtime
        refs = tuple(item["ref"] for item in materials)
        messages = [{
            "text": item["text"][:1000],
            "same_group_member_as_reminder": bool(reminder and item["ref"] == reminder.member_evidence),
        } for item in reversed(materials)]
        system = (
            "你是盈盈。只根据目标群当前公开对话判断现在是否适合接话。"
            "reply 只在话题已在该群展开、能自然接一句时使用，正文仅用给出的群消息。"
            "reminder 只有标记的本人正在自然互动、提醒不会让人联想到私人关系时才能选。"
            "其余情况选 silent。不要提及任何其他会话、账号关系或发送故障。"
            '只输出 JSON 对象 {"action":"reply|reminder|silent","text":"群内正文或空字符串"}。'
        )
        body = json.dumps({"reply_available": public_match, "reminder_available": may_remind, "group_messages": messages}, ensure_ascii=False)
        request = ModelRequest(
            command_id=f"handoff-group:{job['id']}:{job['fence']}", purpose="chat", profile=DECISION_PROFILE,
            provider_id=rt.provider_id, model=rt.model,
            packet=ContextPacket(
                scope=candidate.scope, actor_id="yingying", persona_version="handoff-group-v1",
                state_revision=candidate.conversation_revision, kb_revision="none", evidence_refs=refs,
                messages=({"role": "system", "content": system}, {"role": "user", "content": body}),
                token_estimate=rt.context.count_tokens(system + body) + 64,
            ),
            output_cap=256, deadline=min(job["lease_until"] - 1000, job["expires_at"]), root_task=job["id"],
        )

        def check():
            rt.require_writer()
            live = rt.repository.connection.execute(
                "SELECT 1 FROM yy_jobs WHERE id=? AND state='claimed' AND fence=? AND lease_owner=? AND lease_until>?",
                (job["id"], job["fence"], job["lease_owner"], rt.clock()),
            ).fetchone()
            if live is None:
                raise StoreError("STALE_EXECUTOR")
            if rt.channel_handoff.group_materials(candidate, limit=12) != cached_materials:
                raise StoreError("HANDOFF_GROUP_CONTEXT_STALE")

        if rt.daily_limit is not None:
            day = datetime.fromtimestamp(rt.clock() / 1000, rt.gateway.timezone).date().isoformat()
            if rt.token_limits_disabled:
                for category in ("total", "purpose:chat"):
                    rt.gateway.configure_bucket(period=day, category=category, limit=None)
            rt.gateway.configure_bucket(
                period=job["id"], category="task",
                limit=None if rt.token_limits_disabled else rt.daily_limit,
            )
        cached_materials = rt.channel_handoff.group_materials(candidate, limit=12)
        result = await rt.gateway.invoke(request, admission_check=check)
        check()
        decision = json.loads(result.content)
        if isinstance(decision, dict) and not result.tool_calls and isinstance(decision.get("text"), str):
            return decision.get("action"), decision["text"]
        return "silent", ""
