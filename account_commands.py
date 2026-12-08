"""Private, adapter-authenticated account operations outside model context."""

from uuid import NAMESPACE_URL, uuid5

from .contracts import ScopeKey
from .person import AccountKey
from .store import StoreError

COMMAND = "盈盈账号"
USAGE = "用法：/盈盈账号 查看；发起 <目标平台实例> <目标机器人账号> <目标用户ID>；提交 <验证编号> <验证码>；确认 <验证编号>。"


def parse_command(text):
    parts = text.lstrip().split()
    return parts[1:] if parts and parts[0].removeprefix("/") == COMMAND else None


def is_authorized_administrator(runtime, incoming) -> bool:
    """Verify administrator authority from domain-scoped identity or verified person binding."""
    profile = getattr(runtime, "release_profile", None)
    if profile is None or getattr(profile, "version", None) != "mvp0-plugin-qq-v1":
        return False
    actor = incoming.get("actor")
    route = incoming.get("m3x_route")
    scope_str = incoming.get("scope")
    if actor is None or actor.kind != "member" or not route or not isinstance(scope_str, str):
        return False
    try:
        scope = ScopeKey.parse(scope_str)
    except ValueError:
        return False
    if scope.conversation_type != "private" or not profile.allows_scope(scope_str):
        return False
    key = route.get("account")
    if key is None or (scope.platform_instance, scope.bot_account) != (
        key.platform_instance,
        key.application_id,
    ):
        return False
    for identity in getattr(profile, "admin_identities", ()):
        if (
            identity.platform_instance,
            identity.bot_account,
            identity.external_user_id,
        ) == (scope.platform_instance, scope.bot_account, key.external_id):
            return True
    admin_person_ids = getattr(profile, "admin_person_ids", ())
    persons = getattr(runtime, "persons", None)
    if (
        admin_person_ids
        and persons is not None
        and key.subject_scope == ""
        and key.subject_type in {"user", "user_openid"}
    ):
        row = runtime.repository.connection.execute(
            "SELECT id, revision, person_id FROM yy_person_accounts "
            "WHERE platform_type=? AND platform_instance=? AND application_id=? "
            "AND subject_type=? AND subject_scope=? AND external_id=?",
            (
                key.platform_type,
                key.platform_instance,
                key.application_id,
                key.subject_type,
                key.subject_scope,
                key.external_id,
            ),
        ).fetchone()
        if row is not None and row["person_id"] in admin_person_ids:
            try:
                persons.validate(row["id"], row["revision"], row["person_id"])
            except StoreError:
                return False
            return True
    return False


def inspect_legacy_admins(conn, *, profile, legacy_admin_ids) -> dict:
    """Classify legacy host `admins_id` entries against domain-scoped admin rules."""
    configured_identities = [
        {
            "platform_instance": item.platform_instance,
            "bot_account": item.bot_account,
            "external_user_id": item.external_user_id,
        }
        for item in getattr(profile, "admin_identities", ())
    ]
    configured_person_ids = list(getattr(profile, "admin_person_ids", ()))
    enabled_domains = {
        (acc.platform_instance, acc.self_account)
        for acc in profile.resolved_accounts(include_disabled=False)
    }
    migratable: list[dict] = []
    pending_review: list[dict] = []
    seen_ids: set[str] = set()
    for raw_id in legacy_admin_ids or ():
        bare_id = str(raw_id).strip() if raw_id is not None else ""
        if not bare_id or bare_id in seen_ids:
            continue
        seen_ids.add(bare_id)
        if any(item["external_user_id"] == bare_id for item in configured_identities):
            continue
        if conn is None:
            pending_review.append(
                {
                    "external_user_id": bare_id,
                    "reason": "runtime_unavailable",
                    "candidates": [],
                }
            )
            continue
        rows = conn.execute(
            "SELECT DISTINCT pa.platform_instance, pa.application_id "
            "FROM yy_person_accounts pa "
            "WHERE pa.external_id=? AND pa.subject_scope='' AND pa.subject_type IN ('user','user_openid') "
            "AND EXISTS ("
            "  SELECT 1 FROM yy_m3x_routes r JOIN yy_evidence e ON e.id=r.evidence_id AND e.scope=r.scope "
            "  WHERE r.account_id=pa.id AND r.scope LIKE '%/private/%' AND e.status='active'"
            ") "
            "ORDER BY pa.platform_instance, pa.application_id",
            (bare_id,),
        ).fetchall()
        matches = [
            (row["platform_instance"], row["application_id"])
            for row in rows
            if (row["platform_instance"], row["application_id"]) in enabled_domains
        ]
        if len(matches) == 1:
            migratable.append(
                {
                    "platform_instance": matches[0][0],
                    "bot_account": matches[0][1],
                    "external_user_id": bare_id,
                }
            )
        elif not matches:
            pending_review.append(
                {
                    "external_user_id": bare_id,
                    "reason": "unobserved",
                    "candidates": [],
                }
            )
        else:
            pending_review.append(
                {
                    "external_user_id": bare_id,
                    "reason": "ambiguous_domain",
                    "candidates": [
                        {"platform_instance": p, "bot_account": b} for p, b in matches
                    ],
                }
            )
    return {
        "configured_identities": configured_identities,
        "configured_person_ids": configured_person_ids,
        "migratable": migratable,
        "pending_review": pending_review,
    }


def run_account_command(runtime, incoming, args, *, administrator):
    runtime.require_writer()
    scope = ScopeKey.parse(incoming["scope"])
    route = incoming.get("m3x_route")
    if scope.conversation_type != "private" or not route or not runtime.persons:
        raise StoreError("ACCOUNT_COMMAND_PRIVATE_ONLY")
    if not runtime.release_profile.allows_scope(str(scope)):
        raise StoreError("SCOPE_DENIED")
    persons, key = runtime.persons, route["account"]
    if args == ["查看"]:
        return f"当前平台实例：{scope.platform_instance}\n机器人账号：{scope.bot_account}\n你的用户 ID：{key.external_id}"
    if len(args) == 4 and args[0] == "发起":
        instance, bot, user = args[1:]
        row = runtime.repository.connection.execute(
            "SELECT platform_type,platform_instance,application_id,subject_type,subject_scope,external_id "
            "FROM yy_person_accounts WHERE platform_instance=? AND application_id=? "
            "AND external_id=? AND subject_scope='' AND subject_type IN ('user','user_openid')",
            (instance, bot, user),
        ).fetchall()
        if len(row) != 1:
            raise StoreError("LINK_TARGET_UNKNOWN")
        result = persons.begin_account_link(key=key, scope=str(scope), target_key=AccountKey(*row[0]))
        return ("请在目标账号的私聊中提交以下命令，随后回这里确认。\n"
                f"/{COMMAND} 提交 {result['challenge_id']} {result['code']}")
    if len(args) == 3 and args[0] == "提交":
        persons.submit_account_link(key=key, scope=str(scope), challenge_id=args[1], code=args[2])
        return "已提交。请回到发起账号的私聊确认。"
    if len(args) == 2 and args[0] == "确认":
        persons.confirm_account_link(key=key, scope=str(scope), challenge_id=args[1])
        return "两个账号已确认属于同一个人。"
    if args and args[0] in {"候选", "通过", "拒绝"}:
        if administrator is not True:
            raise StoreError("ADMIN_CAPABILITY_REQUIRED")
        capability = runtime.person_admin_capability
        if args == ["候选"]:
            items = persons.list_link_candidates(capability=capability, limit=10)
            rows = []
            for item in items:
                if item["status"] != "pending":
                    continue
                accounts = [
                    f"{account.get('display_name') or '未命名'}（{account['platform_instance']}/"
                    f"{account['application_id']}/{account['subject_type']}/{account['external_id']}）"
                    for account in item["accounts"]
                ]
                rows.append(f"{item['id']} v{item['revision']} {' ↔ '.join(accounts)}")
            return "\n".join(rows) or "当前没有待核实的账号。"
        if len(args) == 3 and args[0] in {"通过", "拒绝"} and args[2].isascii() and args[2].isdigit() and len(args[2]) <= 12:
            command_id = str(uuid5(NAMESPACE_URL, f"account-review:{scope}:{incoming['external_id']}"))
            persons.review_link_candidate(
                capability=capability, command_id=command_id, candidate_id=args[1],
                expected_revision=int(args[2]), approve=args[0] == "通过",
                operator=incoming["actor"].key, source="administrator_private",
                verification_ref="event:" + command_id,
            )
            return "账号关联审核已记账。"
    return USAGE
