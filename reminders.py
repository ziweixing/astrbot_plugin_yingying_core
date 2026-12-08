"""Explicit user-requested time reminders, separate from self-declared promises."""

import re
from datetime import datetime
from uuid import NAMESPACE_URL, uuid5
from zoneinfo import ZoneInfo

from .contracts import Actor, EvidenceRef, ScopeKey
from .delivery import SpeechRequest
from .memory.links import link_evidence
from .store import StoreError

TZ = ZoneInfo("Asia/Shanghai")
LATE_WINDOW = 86400000
RELATIVE = re.compile(r"^(\d{1,6})\s*(分钟|小时|天)后提醒我\s*(.+)$")
ABSOLUTE = re.compile(r"^(\d{4}-\d{1,2}-\d{1,2})\s+(\d{1,2}:\d{2})\s*提醒我\s*(.+)$")
RESCHEDULE = re.compile(r"^改期提醒\s+([0-9a-f]{4,32})\s+(.+)$", re.I)
CANCEL = re.compile(r"^取消提醒\s+([0-9a-f]{4,32})$", re.I)
EDIT = re.compile(r"^修改提醒\s+([0-9a-f]{4,32})\s+内容\s*(.+)$", re.I)
QUERY = re.compile(r"^查询提醒(?:\s+([0-9a-f]{4,32}))?$", re.I)
QUERY_PAGE = re.compile(r"^(?:我的提醒|查询提醒)\s*第([1-9]\d{0,5})页$")
CONFIRM = re.compile(r"^确认收到提醒\s+([0-9a-f]{4,32})$", re.I)


def parse_time(value, now):
    value = value.strip()
    relative = re.fullmatch(r"(\d{1,6})\s*(分钟|小时|天)后", value)
    if relative:
        amount = int(relative[1])
        if amount < 1:
            return None
        factor = {"分钟": 60000, "小时": 3600000, "天": 86400000}[relative[2]]
        return now + amount * factor
    try:
        local = datetime.strptime(value, "%Y-%m-%d %H:%M").replace(tzinfo=TZ)
        due = int(local.timestamp() * 1000)
        return due if due > now else None
    except (ValueError, OverflowError):
        return None


class Reminders:
    def __init__(self, repository, clock, delivery):
        self.repository, self.clock, self.delivery = repository, clock, delivery

    def sync(self):
        with self.repository.transaction() as conn:
            conn.execute(
                "UPDATE yy_reminders SET state=CASE (SELECT state FROM yy_speeches WHERE id=yy_reminders.speech_id) WHEN 'submitted' THEN 'submitted' WHEN 'confirmed' THEN 'confirmed' WHEN 'uncertain' THEN 'uncertain' WHEN 'failed' THEN 'failed' WHEN 'stale' THEN 'failed' ELSE state END, updated_at=? WHERE state='queued' AND EXISTS(SELECT 1 FROM yy_speeches s WHERE s.id=yy_reminders.speech_id AND s.state IN ('submitted','confirmed','uncertain','failed','stale'))",
                (self.clock(),),
            )

    def process(self, *, source, text, fallback_hint: bool = True):
        """Return local reply for recognized commands; never trust a named actor."""
        self.repository.require_ready()
        text = text.strip()
        relative, absolute = RELATIVE.fullmatch(text), ABSOLUTE.fullmatch(text)
        cancel, change, edit = (
            CANCEL.fullmatch(text),
            RESCHEDULE.fullmatch(text),
            EDIT.fullmatch(text),
        )
        query_match = QUERY.fullmatch(text)
        page_match = QUERY_PAGE.fullmatch(text)
        confirm = CONFIRM.fullmatch(text)
        query = bool(query_match or page_match) or text == "我的提醒"
        if not any((relative, absolute, cancel, change, edit, query, confirm)):
            return (
                "请提供明确时间，例如：10分钟后提醒我喝水，或 2026-11-15 15:30 提醒我开会。"
                if (fallback_hint and "提醒我" in text)
                else None
            )
        actor = Actor.model_validate_json(source["actor_json"])
        if actor.kind != "member":
            raise StoreError("SCOPE_DENIED")
        now, scope = self.clock(), source["scope"]
        self.sync()
        if query:
            prefix = query_match[1].lower() if query_match and query_match[1] else ""
            page = int(page_match[1]) if page_match else 1
            # Exact/prefix lookup can also retrieve cancelled history; redacted data
            # remains hidden. Lists put actionable/unresolved records first.
            excluded = "('redacted')" if prefix else "('cancelled','redacted')"
            rows = self.repository.connection.execute(
                "SELECT id,body,due_at,state FROM yy_reminders "
                "WHERE scope=? AND requester_id=? AND id LIKE ? AND state NOT IN "
                + excluded
                + " ORDER BY CASE WHEN state IN ('acknowledged','expired') THEN 1 ELSE 0 END, due_at, id LIMIT 11 OFFSET ?",
                (scope, actor.key, prefix + "%", (page - 1) * 10),
            ).fetchall()
            if not rows:
                return (
                    "这一页没有你的提醒。" if page > 1 else "当前会话里没有你的提醒。"
                )
            has_more = len(rows) > 10
            rows = rows[:10]
            states = {
                "scheduled": "待提醒",
                "queued": "待发送",
                "submitted": "已提交，未确认送达",
                "confirmed": "已确认",
                "acknowledged": "用户确认收到",
                "uncertain": "结果不明",
                "failed": "发送失败",
                "expired": "已过期，未补发",
                "cancelled": "已取消",
            }
            reply = "你的提醒：\n" + "\n".join(
                f"{r['id']} {datetime.fromtimestamp(r['due_at'] / 1000, TZ):%Y-%m-%d %H:%M} {r['body']}（{states.get(r['state'], r['state'])}）"
                for r in rows
            )
            if has_more:
                reply += (
                    "\n匹配结果较多，请提供更完整的编号。"
                    if prefix
                    else f"\n还有更多，请发送：我的提醒 第{page + 1}页"
                )
            return reply
        if confirm:
            rows = self.repository.connection.execute(
                "SELECT * FROM yy_reminders WHERE scope=? AND requester_id=? AND id LIKE ? AND state IN ('submitted','confirmed','uncertain','acknowledged')",
                (scope, actor.key, confirm[1].lower() + "%"),
            ).fetchall()
            if len(rows) != 1:
                return "没有找到唯一可确认的提醒，请查询并提供准确编号。"
            row = rows[0]
            if row["state"] == "acknowledged":
                return f"已记录提醒 {row['id']} 的收悉确认。"

            def acknowledge(conn):
                current = conn.execute(
                    "SELECT state,revision FROM yy_reminders WHERE id=? AND scope=? AND requester_id=?",
                    (row["id"], scope, actor.key),
                ).fetchone()
                if (
                    current is None
                    or current["revision"] != row["revision"]
                    or current["state"] not in ("submitted", "confirmed", "uncertain")
                ):
                    raise StoreError("REVISION_CONFLICT")
                conn.execute(
                    "UPDATE yy_reminders SET state='acknowledged',latest_evidence_id=?,revision=revision+1,updated_at=? WHERE id=?",
                    (source["id"], now, row["id"]),
                )
                link_evidence(
                    conn,
                    owner_kind="reminder",
                    owner_id=row["id"],
                    evidence_id=source["id"],
                    relation="source",
                )
                conn.execute(
                    "INSERT INTO yy_reminder_events VALUES(?,?,'acknowledge',NULL,NULL,?,?)",
                    (
                        str(uuid5(NAMESPACE_URL, "reminder-ack:" + source["id"])),
                        row["id"],
                        source["id"],
                        now,
                    ),
                )
                return {"id": row["id"]}

            result = self.repository.command(
                "reminder-ack:" + source["id"],
                {"source": source["id"], "id": row["id"], "revision": row["revision"]},
                acknowledge,
            )
            return f"已记录提醒 {result['id']} 的收悉确认。"
        if relative or absolute:
            parsed_scope = ScopeKey.parse(scope)
            if (
                parsed_scope.conversation_type == "group"
                and "_" in parsed_scope.conversation_id
            ):
                return "当前群会话的原生提醒路由暂不可用，这次没有安排提醒。"
            if relative:
                due = parse_time(
                    relative[1] + relative[2] + "后", source["occurred_at"]
                )
                body = relative[3].strip()
            else:
                due = parse_time(absolute[1] + " " + absolute[2], source["occurred_at"])
                body = absolute[3].strip()
            if due is None or due <= now or not body or len(body) > 256:
                return "请提供未来的明确时间和不超过256字的提醒内容。"
            identity = uuid5(NAMESPACE_URL, "yingying-reminder:" + source["id"]).hex[
                :12
            ]
            payload = {
                "source": source["id"],
                "scope": scope,
                "actor": actor.key,
                "due_at": due,
                "body": body,
            }

            def apply(conn):
                conn.execute(
                    "INSERT INTO yy_reminders VALUES(?,?,?,?,?,?,?,?,?,1,'scheduled',NULL,NULL,?,?)",
                    (
                        identity,
                        scope,
                        actor.key,
                        actor.account_id,
                        source["id"],
                        source["id"],
                        body,
                        due,
                        "Asia/Shanghai",
                        now,
                        now,
                    ),
                )
                link_evidence(
                    conn,
                    owner_kind="reminder",
                    owner_id=identity,
                    evidence_id=source["id"],
                    relation="source",
                )
                conn.execute(
                    "INSERT INTO yy_reminder_events VALUES(?,?,'create',NULL,?,?,?)",
                    (
                        str(uuid5(NAMESPACE_URL, "reminder-create:" + source["id"])),
                        identity,
                        due,
                        source["id"],
                        now,
                    ),
                )
                return {"id": identity, "due_at": due}

            result = self.repository.command(
                "reminder-create:" + source["id"], payload, apply
            )
            return f"已安排提醒 {result['id']}，时间 {datetime.fromtimestamp(due / 1000, TZ):%Y-%m-%d %H:%M}（北京时间）：{body}"
        token = (cancel or change or edit)[1].lower()
        rows = self.repository.connection.execute(
            "SELECT * FROM yy_reminders WHERE scope=? AND requester_id=? AND id LIKE ? AND state IN ('scheduled','queued')",
            (scope, actor.key, token + "%"),
        ).fetchall()
        if len(rows) != 1:
            return "没有找到唯一可操作的提醒，请查询提醒并提供准确编号。"
        row = rows[0]
        new_due = parse_time(change[2], source["occurred_at"]) if change else None
        if change and (new_due is None or new_due <= now):
            return "请提供未来的明确时间，例如 2026-11-15 15:30 或 10分钟后。"
        new_body = edit[2].strip() if edit else None
        if edit and (not new_body or len(new_body) > 256):
            return "请提供不超过256字的提醒内容。"
        payload = {
            "source": source["id"],
            "id": row["id"],
            "revision": row["revision"],
            "new_due": new_due,
            "operation": "reschedule" if change else "edit" if edit else "cancel",
            "body": new_body,
        }

        def apply(conn):
            current = conn.execute(
                "SELECT * FROM yy_reminders WHERE id=? AND scope=? AND requester_id=?",
                (row["id"], scope, actor.key),
            ).fetchone()
            if (
                current is None
                or current["revision"] != row["revision"]
                or current["state"] not in ("scheduled", "queued")
            ):
                raise StoreError("REVISION_CONFLICT")
            if (
                current["speech_id"]
                and conn.execute(
                    "SELECT 1 FROM yy_outbox WHERE payload_ref=? AND state IN ('claimed','uncertain')",
                    (current["speech_id"],),
                ).fetchone()
            ):
                raise StoreError("REMINDER_IN_FLIGHT")
            if current["speech_id"]:
                conn.execute(
                    "UPDATE yy_outbox SET state='dead',revision=revision+1,updated_at=? WHERE payload_ref=? AND state='prepared'",
                    (now, current["speech_id"]),
                )
                conn.execute(
                    "UPDATE yy_speeches SET state='stale',revision=revision+1,updated_at=? WHERE id=? AND state='queued'",
                    (now, current["speech_id"]),
                )
            conn.execute(
                "UPDATE yy_reminders SET state=?,due_at=?,body=?,latest_evidence_id=?,speech_id=NULL,dispatch_late=NULL,revision=revision+1,updated_at=? WHERE id=?",
                (
                    "scheduled" if change or edit else "cancelled",
                    new_due if change else current["due_at"],
                    new_body if edit else current["body"],
                    source["id"],
                    now,
                    current["id"],
                ),
            )
            link_evidence(
                conn,
                owner_kind="reminder",
                owner_id=current["id"],
                evidence_id=source["id"],
                relation="source",
            )
            conn.execute(
                "INSERT INTO yy_reminder_events VALUES(?,?,?,?,?,?,?)",
                (
                    str(uuid5(NAMESPACE_URL, "reminder-change:" + source["id"])),
                    current["id"],
                    "reschedule" if change else "edit" if edit else "cancel",
                    current["due_at"],
                    new_due,
                    source["id"],
                    now,
                ),
            )
            return {"id": current["id"]}

        try:
            result = self.repository.command(
                "reminder-change:" + source["id"], payload, apply
            )
        except StoreError as error:
            if error.code in {"REVISION_CONFLICT", "REMINDER_IN_FLIGHT"}:
                return "提醒状态正在变化，请查询后重试。"
            raise
        return (
            f"已改期提醒 {result['id']} 至 {datetime.fromtimestamp(new_due / 1000, TZ):%Y-%m-%d %H:%M}（北京时间）。"
            if change
            else f"已修改提醒 {result['id']} 的内容。"
            if edit
            else f"已取消提醒 {result['id']}。"
        )

    def register_confirmed_draft(
        self,
        conn,
        *,
        reminder_id: str,
        scope: str,
        actor: Actor,
        source_evidence_id: str,
        confirm_evidence_id: str,
        body: str,
        due_at: int,
        now: int,
    ) -> dict:
        """Persist one user-confirmed reminder draft into yy_reminders atomically."""
        parsed_scope = ScopeKey.parse(scope)
        if parsed_scope.conversation_type == "group" and "_" in parsed_scope.conversation_id:
            raise StoreError("SCOPE_DENIED")
        if due_at <= now or not body or len(body) > 256:
            raise StoreError("INVALID_INPUT")
        conn.execute(
            "INSERT INTO yy_reminders VALUES(?,?,?,?,?,?,?,?,?,1,'scheduled',NULL,NULL,?,?)",
            (
                reminder_id,
                scope,
                actor.key,
                actor.account_id,
                source_evidence_id,
                confirm_evidence_id,
                body,
                due_at,
                "Asia/Shanghai",
                now,
                now,
            ),
        )
        link_evidence(
            conn,
            owner_kind="reminder",
            owner_id=reminder_id,
            evidence_id=source_evidence_id,
            relation="source",
        )
        if confirm_evidence_id != source_evidence_id:
            link_evidence(
                conn,
                owner_kind="reminder",
                owner_id=reminder_id,
                evidence_id=confirm_evidence_id,
                relation="source",
            )
        conn.execute(
            "INSERT INTO yy_reminder_events VALUES(?,?,'create',NULL,?,?,?)",
            (
                str(uuid5(NAMESPACE_URL, "reminder-create:" + reminder_id)),
                reminder_id,
                due_at,
                confirm_evidence_id,
                now,
            ),
        )
        return {"id": reminder_id, "due_at": due_at}

    def materialize(self, *, allowed_scope):
        """Create at most one durable notification per current revision."""
        self.repository.require_ready()
        self.sync()
        now = self.clock()
        ids = []
        rows = self.repository.connection.execute(
            "SELECT * FROM yy_reminders WHERE state IN ('scheduled','queued') ORDER BY due_at,id"
        ).fetchall()
        for row in rows:
            if not allowed_scope(row["scope"]):
                continue
            if row["state"] == "queued":
                if row["speech_id"]:
                    ids.append(row["speech_id"])
                continue
            if row["due_at"] > now:
                continue
            if now - row["due_at"] > LATE_WINDOW:
                with self.repository.transaction() as conn:
                    conn.execute(
                        "UPDATE yy_reminders SET state='expired',revision=revision+1,updated_at=? WHERE id=? AND state='scheduled' AND revision=?",
                        (now, row["id"], row["revision"]),
                    )
                continue
            evidence = self.repository.connection.execute(
                "SELECT id,revision FROM yy_evidence WHERE id=? AND scope=? AND status='active'",
                (row["source_evidence_id"], row["scope"]),
            ).fetchone()
            if not evidence:
                continue
            with self.repository.transaction() as conn:
                conn.execute(
                    "UPDATE yy_reminders SET dispatch_late=COALESCE(dispatch_late,?) WHERE id=? AND state='scheduled' AND revision=?",
                    (int(now > row["due_at"]), row["id"], row["revision"]),
                )
                current_row = conn.execute(
                    "SELECT dispatch_late FROM yy_reminders WHERE id=?", (row["id"],)
                ).fetchone()
            body = (
                ("（补发，已迟到）" if current_row[0] else "")
                + "提醒你："
                + row["body"]
                + "（编号 "
                + row["id"]
                + "）"
            )
            speech = self.delivery.enqueue(
                SpeechRequest(
                    command_id=f"reminder-notice:{row['id']}:{row['revision']}",
                    scope=row["scope"],
                    cause_id=f"reminder:{row['id']}:{row['revision']}",
                    purpose="service_notification",
                    text=body,
                    expected_conversation_revision=0,
                    expires_at=row["due_at"] + LATE_WINDOW,
                    evidence_refs=(
                        EvidenceRef(id=evidence["id"], revision=evidence["revision"]),
                    ),
                )
            )
            with self.repository.transaction() as conn:
                conn.execute(
                    "UPDATE yy_reminders SET state='queued',speech_id=?,updated_at=? WHERE id=? AND state='scheduled' AND revision=?",
                    (speech["id"], now, row["id"], row["revision"]),
                )
            ids.append(speech["id"])
        return ids

    def validate_notice(self, speech_id, scope):
        row = self.repository.connection.execute(
            "SELECT r.* FROM yy_reminders r JOIN yy_evidence e ON e.id=r.source_evidence_id AND e.scope=r.scope AND e.status='active' WHERE r.speech_id=? AND r.scope=? AND r.state='queued'",
            (speech_id, scope),
        ).fetchone()
        if (
            row is None
            or row["due_at"] > self.clock()
            or self.clock() - row["due_at"] > LATE_WINDOW
        ):
            raise StoreError("REMINDER_NOT_ACTIVE")
        return row
