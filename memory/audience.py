"""Explicit, local-only approval and revalidation for cross-scene claims."""

import re

from ..contracts import ScopeKey
from ..store import StoreError

_RESTRICTED = re.compile(
    r"保密|秘密|仅供本群|偷偷告诉|泄露|泄漏|不要告诉|别告诉|不能告诉|不许说|私下|限本群|只在这里|转告|转述|别外传|不要外传|不许外传|不得外传|不可外传|不要透露|不能透露|别透露|私密|密码|验证码|身份证|住址|银行卡|病历|诊断|电话(?:号码)?|抑郁|癌症|怀孕|性取向|工资|薪水|存款|债务|手机号|家庭住址|住在哪里",
    re.I,
)
_SAFE_PREFERENCE_VALUE = re.compile(
    r"^(?:红色|橙色|黄色|绿色|蓝色|紫色|白色|黑色|粉色|纸鹤|折纸|绘画|阅读|音乐|散步|园艺|摄影)$"
)
_SAFE_PREFERENCE_ASPECT = re.compile(
    r"^(?:颜色偏好|颜色喜好|色彩偏好|兴趣爱好|休闲爱好|手工爱好|纸鹤颜色偏好|纸鹤颜色喜好|"
    r"colou?r preference(?: for paper cranes)?|hobby preference)$",
    re.I,
)


def safe_ordinary_person(candidate):
    """Automatic sharing is limited to a deliberately narrow, non-sensitive vocabulary."""
    return bool(
        _SAFE_PREFERENCE_VALUE.fullmatch(candidate.value.strip())
        and _SAFE_PREFERENCE_ASPECT.fullmatch(candidate.aspect.strip())
        and not _RESTRICTED.search(candidate.aspect + candidate.condition_key)
        and not candidate.condition_key
    )


def _aspect_grounded(candidate, text):
    aspect = candidate.aspect.lower()
    return not ("纸鹤" in aspect or "paper cranes" in aspect) or "纸鹤" in text


def safe_person_source(candidate, text):
    """Accept only an unqualified, complete and narrow ordinary-preference sentence."""
    match = re.fullmatch(
        r"\s*(?:(?:记住|测试记忆)[:：]\s*)?我喜欢"
        r"(?P<value>红色|橙色|黄色|绿色|蓝色|紫色|白色|黑色|粉色|纸鹤|折纸|绘画|阅读|音乐|散步|园艺|摄影)"
        r"(?:的纸鹤)?(?:[，,]请(?:以后)?记住)?[。！!\s]*",
        text,
    )
    return bool(
        match
        and match.group("value") == candidate.value.strip()
        and _aspect_grounded(candidate, text)
    )


def correction_previous_value(candidate, text):
    """Return the explicitly named former value for a narrow ordinary correction."""
    match = re.fullmatch(
        r"\s*(?:更正|纠正)[:：]?\s*(?:以前|之前)喜欢"
        r"(?P<old>红色|橙色|黄色|绿色|蓝色|紫色|白色|黑色|粉色|纸鹤|折纸|绘画|阅读|音乐|散步|园艺|摄影)"
        r"(?:的纸鹤)?[，,](?:现在|如今)喜欢"
        r"(?P<value>红色|橙色|黄色|绿色|蓝色|紫色|白色|黑色|粉色|纸鹤|折纸|绘画|阅读|音乐|散步|园艺|摄影)"
        r"(?:的纸鹤)?[。！!\s]*",
        text,
    )
    return (
        match.group("old")
        if match
        and match.group("value") == candidate.value.strip()
        and _aspect_grounded(candidate, text)
        else None
    )


def safe_person_correction(candidate, text):
    return correction_previous_value(candidate, text) is not None


def _review_source(conn, evidence_id, scope):
    row = conn.execute(
        "SELECT e.quoted_sources_json,p.text FROM yy_evidence e JOIN yy_payloads p "
        "ON p.id=e.payload_ref AND p.owner_evidence_id=e.id AND p.scope=e.scope AND p.status='active' "
        "WHERE e.id=? AND e.scope=? AND e.status='active'",
        (evidence_id, scope),
    ).fetchone()
    if (
        row is None
        or row["quoted_sources_json"] != "[]"
        or _RESTRICTED.search(row["text"])
    ):
        raise StoreError("MEMORY_PRIVATE_OR_UNREVIEWABLE")
    return row["text"]


class Audience:
    def __init__(self, repository, *, administrator_capability):
        if administrator_capability is None:
            raise StoreError("ADMIN_CAPABILITY_REQUIRED")
        self.repository = repository
        self._capability = administrator_capability

    def approve_person(self, *, claim_id, capability):
        """Approve a manually reviewed, direct group fact for its verified person.

        The trusted local caller must review confidentiality and sensitivity; this
        routine never treats a model response as an audience grant.
        """
        if capability is not self._capability:
            raise StoreError("ADMIN_CAPABILITY_REQUIRED")
        with self.repository.transaction() as conn:
            self._approve_person(conn, claim_id)

    def _approve_person(self, conn, claim_id):
        claim = conn.execute(
            "SELECT * FROM yy_claims WHERE id=? AND status='active'", (claim_id,)
        ).fetchone()
        if claim is None or ScopeKey.parse(claim["scope"]).conversation_type != "group":
            raise StoreError("SCOPE_DENIED")
        roots = conn.execute(
            "SELECT e.id,e.actor_id,r.account_id,a.person_id,a.revision AS account_revision,l.relation "
            "FROM yy_evidence_links l JOIN yy_evidence e ON e.id=l.evidence_id AND e.status='active' AND e.scope=? "
            "LEFT JOIN yy_m3x_routes r ON r.evidence_id=e.id AND r.scope=e.scope "
            "LEFT JOIN yy_person_accounts a ON a.id=r.account_id "
            "WHERE l.owner_kind='claim' AND l.owner_id=?",
            (claim["scope"], claim_id),
        ).fetchall()
        count = conn.execute(
            "SELECT count(*) FROM yy_evidence_links WHERE owner_kind='claim' AND owner_id=?",
            (claim_id,),
        ).fetchone()[0]
        if (
            not roots
            or len(roots) != count
            or any(
                r["relation"] != "supports"
                or r["actor_id"] != claim["subject_id"]
                or not r["person_id"]
                or not conn.execute(
                    "SELECT 1 FROM yy_claim_spans WHERE claim_id=? AND evidence_id=? AND quote_index=-1 AND author_id=?",
                    (claim_id, r["id"], claim["subject_id"]),
                ).fetchone()
                for r in roots
            )
        ):
            raise StoreError("UNTRUSTED_IDENTITY")
        for root in roots:
            _review_source(conn, root["id"], claim["scope"])
        accounts = {r["account_id"] for r in roots}
        people = {r["person_id"] for r in roots}
        if len(accounts) != 1 or len(people) != 1:
            raise StoreError("UNTRUSTED_IDENTITY")
        conn.execute(
            "INSERT INTO yy_claim_audiences VALUES(?,1,'person',1,?,?,?) "
            "ON CONFLICT(claim_id) DO UPDATE SET revision=revision+1,kind='person',active=1,person_id=excluded.person_id,source_account_id=excluded.source_account_id,source_account_revision=excluded.source_account_revision",
            (
                claim_id,
                next(iter(people)),
                next(iter(accounts)),
                roots[0]["account_revision"],
            ),
        )

    def revoke(self, *, claim_id, capability):
        if capability is not self._capability:
            raise StoreError("ADMIN_CAPABILITY_REQUIRED")
        with self.repository.transaction() as conn:
            conn.execute(
                "UPDATE yy_claim_audiences SET active=0,revision=revision+1 WHERE claim_id=?",
                (claim_id,),
            )

    def _approve_group(self, conn, claim_id, *, general=False):
        import json

        claim = conn.execute(
            "SELECT * FROM yy_claims WHERE id=? AND status='active'", (claim_id,)
        ).fetchone()
        if not claim or ScopeKey.parse(claim["scope"]).conversation_type != "group":
            raise StoreError("SCOPE_DENIED")
        value = json.loads(claim["value_json"])
        roots = conn.execute(
            "SELECT l.evidence_id,l.relation,e.actor_id,e.revision,r.account_id FROM yy_evidence_links l "
            "JOIN yy_evidence e ON e.id=l.evidence_id AND e.scope=? AND e.status='active' "
            "JOIN yy_m3x_routes r ON r.evidence_id=e.id AND r.scope=e.scope "
            "WHERE l.owner_kind='claim' AND l.owner_id=?",
            (claim["scope"], claim_id),
        ).fetchall()
        count = conn.execute(
            "SELECT count(*) FROM yy_evidence_links WHERE owner_kind='claim' AND owner_id=?",
            (claim_id,),
        ).fetchone()[0]
        if not roots or len(roots) != count:
            raise StoreError("UNTRUSTED_IDENTITY")
        for root in roots:
            text = _review_source(conn, root["evidence_id"], claim["scope"])
            match = re.fullmatch(
                r"\s*(?P<event>纸鹤展览|书画展览|摄影展览|花卉展览)(?:在|于)(?P<place>公园|图书馆|博物馆|广场|展览馆)(?:举办|举行|开放)[。！!\s]*",
                text,
            )
            if (
                root["relation"] != "supports"
                or root["actor_id"] != claim["subject_id"]
                or re.search(r"[我你他她]|自己|本人", text)
                or (
                    not general
                    and (
                        not match
                        or not (
                            (
                                claim["aspect"]
                                in {
                                    match.group("event") + "地点",
                                    match.group("event") + "场所",
                                }
                                and value == match.group("place")
                            )
                            or (claim["aspect"] == "活动事件" and value == text.strip())
                        )
                    )
                )
                or not conn.execute(
                    "SELECT 1 FROM yy_claim_spans WHERE claim_id=? AND evidence_id=? AND evidence_revision=? AND quote_index=-1 AND author_id=?",
                    (
                        claim_id,
                        root["evidence_id"],
                        root["revision"],
                        claim["subject_id"],
                    ),
                ).fetchone()
            ):
                raise StoreError("MEMORY_PRIVATE_OR_UNREVIEWABLE")
        conn.execute(
            "INSERT INTO yy_claim_audiences VALUES(?,1,'group',1,NULL,NULL,NULL) "
            "ON CONFLICT(claim_id) DO UPDATE SET revision=revision+1,kind='group',active=1,person_id=NULL,source_account_id=NULL,source_account_revision=NULL",
            (claim_id,),
        )

    def approve_group(self, *, claim_id, capability):
        """Approve a structurally verified general group fact without rewriting it."""
        if capability is not self._capability:
            raise StoreError("ADMIN_CAPABILITY_REQUIRED")
        with self.repository.transaction() as conn:
            self._approve_group(conn, claim_id)

    def record_self_reply(self, *, receipt_evidence_id, capability, now):
        """Record the verifiable fact of a confirmed group reply, after local review."""
        import json
        from uuid import NAMESPACE_URL, uuid5
        from .links import link_evidence

        if capability is not self._capability:
            raise StoreError("ADMIN_CAPABILITY_REQUIRED")
        with self.repository.transaction() as conn:
            row = conn.execute(
                "SELECT s.id,s.scope,s.state,s.source_refs_json,e.revision "
                "FROM yy_delivery_receipts r JOIN yy_delivery_attempts a ON a.id=r.attempt_id "
                "JOIN yy_speeches s ON s.id=a.speech_id JOIN yy_evidence e ON e.id=r.evidence_id "
                "WHERE r.evidence_id=? AND r.kind='confirmed' AND e.status='active' AND e.scope=s.scope",
                (receipt_evidence_id,),
            ).fetchone()
            if (
                not row
                or row["state"] != "confirmed"
                or ScopeKey.parse(row["scope"]).conversation_type != "group"
            ):
                raise StoreError("SCOPE_DENIED")
            refs = json.loads(row["source_refs_json"])
            for ref in refs:
                if not conn.execute(
                    "SELECT 1 FROM yy_evidence WHERE id=? AND scope=? AND status='active' AND revision=?",
                    (ref["id"], row["scope"], ref["revision"]),
                ).fetchone():
                    raise StoreError("STALE_CONTEXT")
                _review_source(conn, ref["id"], row["scope"])
            claim_id = str(
                uuid5(NAMESPACE_URL, "self-confirmed-reply:" + receipt_evidence_id)
            )
            existing = conn.execute(
                "SELECT id FROM yy_claims WHERE id=?", (claim_id,)
            ).fetchone()
            if existing:
                return claim_id
            conn.execute(
                "INSERT INTO yy_claims VALUES(?,1,?,?,?,'scope',?,?,? ,?,'reported','active',?,NULL,NULL,0,?,50)",
                (
                    claim_id,
                    now,
                    now,
                    row["scope"],
                    "self:yingying",
                    "群聊经历",
                    "",
                    json.dumps("我曾在群聊中回复过消息", ensure_ascii=False),
                    now,
                    now,
                ),
            )
            for evidence_id in {receipt_evidence_id, *(ref["id"] for ref in refs)}:
                link_evidence(
                    conn,
                    owner_kind="claim",
                    owner_id=claim_id,
                    evidence_id=evidence_id,
                    relation="supports",
                )
                revision = conn.execute(
                    "SELECT revision FROM yy_evidence WHERE id=?", (evidence_id,)
                ).fetchone()[0]
                conn.execute(
                    "INSERT INTO yy_self_memory_roots VALUES(?,?,?)",
                    (claim_id, evidence_id, revision),
                )
            conn.execute(
                "INSERT INTO yy_self_memory_origin VALUES(?,?,?)",
                (claim_id, row["id"], receipt_evidence_id),
            )
            conn.execute(
                "INSERT INTO yy_claim_audiences VALUES(?,1,'self',1,NULL,NULL,NULL)",
                (claim_id,),
            )
            return claim_id


def validate_person_grant(conn, grant, *, scope, actor_id):
    """Revalidate every identity and root; return original scoped roots and revisions."""
    row = conn.execute(
        "SELECT c.scope,c.subject_id,c.revision AS claim_revision,c.status,a.revision AS audience_revision,"
        "a.active,a.kind,a.person_id,a.source_account_id,a.source_account_revision,"
        "sa.person_id AS source_person,sa.revision AS source_revision "
        "FROM yy_claims c JOIN yy_claim_audiences a ON a.claim_id=c.id "
        "LEFT JOIN yy_person_accounts sa ON sa.id=a.source_account_id WHERE c.id=?",
        (grant.claim_id,),
    ).fetchone()
    target = conn.execute(
        "SELECT e.actor_id,e.scope,e.status,r.account_id,a.revision,a.person_id "
        "FROM yy_evidence e JOIN yy_m3x_routes r ON r.evidence_id=e.id AND r.scope=e.scope "
        "JOIN yy_person_accounts a ON a.id=r.account_id WHERE e.id=?",
        (grant.target_evidence_id,),
    ).fetchone()
    if (
        row is None
        or row["status"] != "active"
        or not row["active"]
        or row["kind"] != "person"
        or row["scope"] == scope
        or ScopeKey.parse(row["scope"]).conversation_type != "group"
        or row["claim_revision"] != grant.claim_revision
        or row["audience_revision"] != grant.audience_revision
        or row["person_id"] != grant.person_id
        or row["source_person"] != grant.person_id
        or row["source_revision"] != row["source_account_revision"]
        or target is None
        or target["scope"] != scope
        or target["actor_id"] != actor_id
        or target["status"] != "active"
        or target["account_id"] != grant.target_account_id
        or target["revision"] != grant.target_account_revision
        or target["person_id"] != grant.person_id
    ):
        raise StoreError("MEMORY_AUDIENCE_STALE")
    roots = conn.execute(
        "SELECT l.evidence_id,l.relation,e.scope,e.status,e.revision,e.actor_id,r.account_id "
        "FROM yy_evidence_links l LEFT JOIN yy_evidence e ON e.id=l.evidence_id "
        "LEFT JOIN yy_m3x_routes r ON r.evidence_id=e.id AND r.scope=e.scope "
        "WHERE l.owner_kind='claim' AND l.owner_id=?",
        (grant.claim_id,),
    ).fetchall()
    if not roots or any(
        root["relation"] != "supports"
        or root["scope"] != row["scope"]
        or root["status"] != "active"
        or root["actor_id"] != row["subject_id"]
        or root["account_id"] != row["source_account_id"]
        or not conn.execute(
            "SELECT 1 FROM yy_claim_spans WHERE claim_id=? AND evidence_id=? AND evidence_revision=? AND quote_index=-1 AND author_id=?",
            (grant.claim_id, root["evidence_id"], root["revision"], row["subject_id"]),
        ).fetchone()
        for root in roots
    ):
        raise StoreError("MEMORY_AUDIENCE_STALE")
    return {root["evidence_id"]: root["revision"] for root in roots}


def validate_shared_evidence(conn, grants, refs, *, scope, actor_id):
    """Validate grants and pin each foreign root to an explicitly supplied revision."""
    by_id = {ref.id: ref.revision for ref in refs}
    authorized = {}
    seen = set()
    for grant in grants or ():
        if grant.claim_id in seen or grant.target_evidence_id not in by_id:
            raise StoreError("MEMORY_AUDIENCE_STALE")
        seen.add(grant.claim_id)
        roots = validate_memory_grant(conn, grant, scope=scope, actor_id=actor_id)
        if any(by_id.get(identity) != revision for identity, revision in roots.items()):
            raise StoreError("MEMORY_AUDIENCE_STALE")
        for identity, revision in roots.items():
            if identity in authorized and authorized[identity] != revision:
                raise StoreError("MEMORY_AUDIENCE_STALE")
            authorized[identity] = revision
    return authorized


def validate_self_grant(conn, grant, *, scope, actor_id):
    row = conn.execute(
        "SELECT c.scope,c.revision AS claim_revision,c.status,a.revision AS audience_revision,a.active,a.kind,"
        "o.speech_id,o.receipt_evidence_id,s.state AS speech_state "
        "FROM yy_claims c JOIN yy_claim_audiences a ON a.claim_id=c.id "
        "JOIN yy_self_memory_origin o ON o.claim_id=c.id JOIN yy_speeches s ON s.id=o.speech_id WHERE c.id=?",
        (grant.claim_id,),
    ).fetchone()
    target = conn.execute(
        "SELECT e.actor_id,e.scope,e.status,r.account_id,a.revision,a.person_id "
        "FROM yy_evidence e JOIN yy_m3x_routes r ON r.evidence_id=e.id AND r.scope=e.scope "
        "JOIN yy_person_accounts a ON a.id=r.account_id WHERE e.id=?",
        (grant.target_evidence_id,),
    ).fetchone()
    if (
        not row
        or row["status"] != "active"
        or row["kind"] != "self"
        or not row["active"]
        or row["scope"] == scope
        or ScopeKey.parse(row["scope"]).conversation_type != "group"
        or row["claim_revision"] != grant.claim_revision
        or row["audience_revision"] != grant.audience_revision
        or row["speech_state"] != "confirmed"
        or target is None
        or target["scope"] != scope
        or target["status"] != "active"
        or target["actor_id"] != actor_id
        or target["account_id"] != grant.target_account_id
        or target["revision"] != grant.target_account_revision
        or target["person_id"] != grant.person_id
    ):
        raise StoreError("MEMORY_AUDIENCE_STALE")
    receipt = conn.execute(
        "SELECT 1 FROM yy_delivery_receipts r JOIN yy_delivery_attempts a ON a.id=r.attempt_id "
        "WHERE r.evidence_id=? AND r.kind='confirmed' AND a.speech_id=?",
        (row["receipt_evidence_id"], row["speech_id"]),
    ).fetchone()
    roots = conn.execute(
        "SELECT l.evidence_id,e.scope,e.status,e.revision FROM yy_evidence_links l "
        "LEFT JOIN yy_evidence e ON e.id=l.evidence_id WHERE l.owner_kind='claim' AND l.owner_id=?",
        (grant.claim_id,),
    ).fetchall()
    snapshots = dict(
        conn.execute(
            "SELECT evidence_id,revision FROM yy_self_memory_roots WHERE claim_id=?",
            (grant.claim_id,),
        )
    )
    if (
        not receipt
        or not roots
        or len(snapshots) != len(roots)
        or not any(r["evidence_id"] == row["receipt_evidence_id"] for r in roots)
        or any(
            r["scope"] != row["scope"]
            or r["status"] != "active"
            or snapshots.get(r["evidence_id"]) != r["revision"]
            for r in roots
        )
    ):
        raise StoreError("MEMORY_AUDIENCE_STALE")
    return {root["evidence_id"]: root["revision"] for root in roots}


def validate_memory_grant(conn, grant, *, scope, actor_id):
    if conn.execute(
        "SELECT 1 FROM yy_evidence_links l JOIN yy_work_versions w ON w.evidence_id=l.evidence_id "
        "WHERE l.owner_kind='claim' AND l.owner_id=? LIMIT 1",
        (grant.claim_id,),
    ).fetchone():
        raise StoreError("MEMORY_AUDIENCE_STALE")
    row = conn.execute(
        "SELECT kind FROM yy_claim_audiences WHERE claim_id=?", (grant.claim_id,)
    ).fetchone()
    if not row:
        raise StoreError("MEMORY_AUDIENCE_STALE")
    if row["kind"] == "self":
        return validate_self_grant(conn, grant, scope=scope, actor_id=actor_id)
    if row["kind"] == "group":
        return validate_group_grant(conn, grant, scope=scope, actor_id=actor_id)
    return validate_person_grant(conn, grant, scope=scope, actor_id=actor_id)


def validate_group_grant(conn, grant, *, scope, actor_id):
    row = conn.execute(
        "SELECT c.scope,c.subject_id,c.revision AS claim_revision,c.status,a.revision AS audience_revision,a.active,a.kind "
        "FROM yy_claims c JOIN yy_claim_audiences a ON a.claim_id=c.id WHERE c.id=?",
        (grant.claim_id,),
    ).fetchone()
    target = conn.execute(
        "SELECT e.actor_id,e.scope,e.status,r.account_id,a.revision,a.person_id "
        "FROM yy_evidence e JOIN yy_m3x_routes r ON r.evidence_id=e.id AND r.scope=e.scope "
        "JOIN yy_person_accounts a ON a.id=r.account_id WHERE e.id=?",
        (grant.target_evidence_id,),
    ).fetchone()
    if (
        not row
        or row["status"] != "active"
        or row["kind"] != "group"
        or not row["active"]
        or row["scope"] == scope
        or ScopeKey.parse(row["scope"]).conversation_type != "group"
        or row["claim_revision"] != grant.claim_revision
        or row["audience_revision"] != grant.audience_revision
        or target is None
        or target["scope"] != scope
        or target["status"] != "active"
        or target["actor_id"] != actor_id
        or target["account_id"] != grant.target_account_id
        or target["revision"] != grant.target_account_revision
        or target["person_id"] != grant.person_id
    ):
        raise StoreError("MEMORY_AUDIENCE_STALE")
    roots = conn.execute(
        "SELECT l.evidence_id,l.relation,e.scope,e.status,e.revision,e.actor_id,r.account_id "
        "FROM yy_evidence_links l LEFT JOIN yy_evidence e ON e.id=l.evidence_id "
        "LEFT JOIN yy_m3x_routes r ON r.evidence_id=e.id AND r.scope=e.scope "
        "WHERE l.owner_kind='claim' AND l.owner_id=?",
        (grant.claim_id,),
    ).fetchall()
    if not roots or any(
        root["relation"] != "supports"
        or root["scope"] != row["scope"]
        or root["status"] != "active"
        or root["actor_id"] != row["subject_id"]
        or not root["account_id"]
        or not conn.execute(
            "SELECT 1 FROM yy_claim_spans WHERE claim_id=? AND evidence_id=? AND evidence_revision=? AND quote_index=-1 AND author_id=?",
            (grant.claim_id, root["evidence_id"], root["revision"], row["subject_id"]),
        ).fetchone()
        for root in roots
    ):
        raise StoreError("MEMORY_AUDIENCE_STALE")
    return {root["evidence_id"]: root["revision"] for root in roots}
