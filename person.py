"""Internal account candidates, verified associations and binding audits."""

import hashlib
import re
import secrets
import unicodedata
from dataclasses import dataclass
from uuid import uuid4

from .contracts import ScopeKey
from .memory.person_impressions import invalidate_impressions_for_person_unbind
from .memory.projections import invalidate
from .store import StoreError

NICKNAME_WINDOW_MS = 30 * 24 * 60 * 60 * 1000
LINK_CHALLENGE_TTL_MS = 10 * 60 * 1000
NICKNAME_MATCH_LIMIT = 20
ACCOUNT_KEY_FILTER = (
    "platform_type=? AND platform_instance=? AND application_id=? "
    "AND subject_type=? AND subject_scope=? AND external_id=?"
)
SELF_PROOF_SOURCE = "dual_account_proof"


def _identifier(value):
    return isinstance(value, str) and bool(value.strip()) and len(value) <= 256


def _nickname_key(value):
    return unicodedata.normalize("NFKC", value).strip().casefold() if isinstance(value, str) else ""


@dataclass(frozen=True)
class AccountKey:
    platform_type: str
    platform_instance: str
    application_id: str
    subject_type: str
    subject_scope: str
    external_id: str

    def __post_init__(self):
        for value in (
            self.platform_type,
            self.platform_instance,
            self.application_id,
            self.subject_type,
            self.external_id,
        ):
            if not isinstance(value, str) or not value.strip() or len(value) > 256:
                raise StoreError("UNTRUSTED_IDENTITY")
        if not isinstance(self.subject_scope, str) or len(self.subject_scope) > 256:
            raise StoreError("UNTRUSTED_IDENTITY")
        if self.subject_type == "group_member_openid" and not self.subject_scope:
            raise StoreError("UNTRUSTED_IDENTITY")

    def values(self):
        return (
            self.platform_type,
            self.platform_instance,
            self.application_id,
            self.subject_type,
            self.subject_scope,
            self.external_id,
        )


class PersonService:
    """Trusted callers supply account keys and currently authorized scopes."""

    def __init__(self, repository, clock, *, administrator_capability, scope_allowed=None):
        if administrator_capability is None:
            raise StoreError("ADMIN_CAPABILITY_REQUIRED")
        self.repository, self.clock = repository, clock
        self._administrator_capability = administrator_capability
        self._scope_allowed = scope_allowed

    @property
    def links_enabled(self):
        return self._scope_allowed is not None

    def _can_view(self, scope):
        return self.links_enabled and self._scope_allowed(scope) is True

    @staticmethod
    def _find_account(conn, key):
        if not isinstance(key, AccountKey):
            raise StoreError("UNTRUSTED_IDENTITY")
        return conn.execute(
            "SELECT id,revision,person_id FROM yy_person_accounts WHERE " + ACCOUNT_KEY_FILTER,
            key.values(),
        ).fetchone()

    def _ensure_account(self, conn, key):
        if not isinstance(key, AccountKey):
            raise StoreError("UNTRUSTED_IDENTITY")
        conn.execute(
            "INSERT INTO yy_person_accounts VALUES(?,?,?,?,?,?,?,1,NULL) "
            "ON CONFLICT(platform_type,platform_instance,application_id,subject_type,subject_scope,external_id) DO NOTHING",
            (str(uuid4()), *key.values()),
        )
        return dict(self._find_account(conn, key))

    def ensure_account(self, key):
        self.repository.require_ready()
        with self.repository.transaction() as conn:
            return self._ensure_account(conn, key)

    def create_person(
        self, *, capability, command_id, operator, source, verification_ref
    ):
        self.repository.require_ready()
        self._authorize(capability, operator, source, verification_ref)
        payload = {
            "operation": "person-create",
            "operator": operator,
            "source": source,
            "verification_ref": verification_ref,
        }

        def apply(conn):
            person = str(uuid4())
            conn.execute("INSERT INTO yy_persons VALUES(?,?)", (person, self.clock()))
            return {"person_id": person}

        return self.repository.command(command_id, payload, apply)

    def _require_admin(self, capability):
        if capability is not self._administrator_capability:
            raise StoreError("ADMIN_CAPABILITY_REQUIRED")

    def _authorize(self, capability, operator, source, verification_ref):
        self._require_admin(capability)
        if any(
            not isinstance(x, str) or not x.strip() or len(x) > 512
            for x in (operator, source, verification_ref)
        ):
            raise StoreError("VERIFICATION_REQUIRED")

    def bind(
        self,
        *,
        capability,
        command_id,
        account_id,
        person_id,
        expected_revision,
        operator,
        source,
        verification_ref,
        expected_person_id=None,
    ):
        self.repository.require_ready()
        self._authorize(capability, operator, source, verification_ref)
        if type(expected_revision) is not int or expected_revision < 1:
            raise StoreError("INVALID_INPUT")
        payload = {
            "operation": "bind",
            "account_id": account_id,
            "person_id": person_id,
            "expected_revision": expected_revision,
            "expected_person_id": expected_person_id,
            "operator": operator,
            "source": source,
            "verification_ref": verification_ref,
        }

        def apply(conn):
            old = conn.execute(
                "SELECT revision,person_id FROM yy_person_accounts WHERE id=?",
                (account_id,),
            ).fetchone()
            if old is None or old["revision"] != expected_revision:
                raise StoreError("REVISION_CONFLICT")
            if old["person_id"] != expected_person_id:
                raise StoreError("BINDING_CONFLICT")
            if (
                person_id is not None
                and not conn.execute(
                    "SELECT 1 FROM yy_persons WHERE id=?", (person_id,)
                ).fetchone()
            ):
                raise StoreError("PERSON_NOT_FOUND")
            if old["person_id"] == person_id:
                raise StoreError("BINDING_UNCHANGED")
            now = self.clock()
            audit = (operator, source, verification_ref, now)
            revision = self._change_binding(conn, account_id, old, person_id, audit)
            self._reconcile_links(conn, account_id, audit)
            if person_id is None and old["person_id"] is not None:
                invalidate_impressions_for_person_unbind(
                    conn,
                    account_id=account_id,
                    old_person_id=old["person_id"],
                    now_ms=now,
                )
            return {"account_id": account_id, "person_id": person_id, "revision": revision}

        return self.repository.command(command_id, payload, apply)

    def merge_persons(
        self,
        *,
        capability,
        command_id,
        source_person_id,
        target_person_id,
        operator,
        source,
        verification_ref,
    ):
        self.repository.require_ready()
        self._authorize(capability, operator, source, verification_ref)
        if any(
            not isinstance(x, str) or not x.strip() or len(x) > 256
            for x in (source_person_id, target_person_id)
        ):
            raise StoreError("INVALID_INPUT")
        payload = {
            "operation": "merge-persons",
            "source_person_id": source_person_id,
            "target_person_id": target_person_id,
            "operator": operator,
            "source": source,
            "verification_ref": verification_ref,
        }

        def apply(conn):
            if source_person_id == target_person_id:
                raise StoreError("PERSON_SAME")
            for person_id in (source_person_id, target_person_id):
                if not conn.execute(
                    "SELECT 1 FROM yy_persons WHERE id=?", (person_id,)
                ).fetchone():
                    raise StoreError("PERSON_NOT_FOUND")
            accounts = conn.execute(
                "SELECT id,revision,person_id FROM yy_person_accounts WHERE person_id=? ORDER BY id",
                (source_person_id,),
            ).fetchall()
            audit = (operator, source, verification_ref, self.clock())
            moved = []
            for account in accounts:
                revision = self._change_binding(conn, account["id"], account, target_person_id, audit)
                moved.append({"account_id": account["id"], "revision": revision})
            if self._has_links_schema(conn):
                links = conn.execute(
                    "UPDATE yy_person_link_candidates SET person_id=?,revision=revision+1,updated_at=? "
                    "WHERE person_id=? AND status='confirmed' RETURNING id",
                    (target_person_id, audit[-1], source_person_id),
                ).fetchall()
                for link in links:
                    self._link_audit(conn, "merged", audit, candidate_id=link["id"])
            return {
                "source_person_id": source_person_id,
                "target_person_id": target_person_id,
                "moved": moved,
            }

        return self.repository.command(command_id, payload, apply)

    @staticmethod
    def _change_binding(conn, account_id, old, person_id, audit):
        operator, source, verification_ref, now = audit
        revision = old["revision"] + 1
        changed = conn.execute(
            "UPDATE yy_person_accounts SET person_id=?,revision=? WHERE id=? AND revision=? AND person_id IS ?",
            (person_id, revision, account_id, old["revision"], old["person_id"]),
        ).rowcount
        if changed != 1:
            raise StoreError("REVISION_CONFLICT")
        conn.execute(
            "INSERT INTO yy_person_binding_audit VALUES(?,?,?,?,?,?,?,?,?)",
            (str(uuid4()), account_id, revision, old["person_id"], person_id, operator, source, verification_ref, now),
        )
        invalidate(conn, (("person_account", account_id),), now=now)
        conn.execute(
            "UPDATE yy_outbox SET state='dead',revision=revision+1,updated_at=? "
            "WHERE kind='speech' AND state='prepared' AND payload_ref IN "
            "(SELECT speech_id FROM yy_m3x_speech_identity WHERE account_id=?)",
            (now, account_id),
        )
        conn.execute(
            "UPDATE yy_speeches SET state='stale',revision=revision+1,updated_at=? WHERE state='queued' "
            "AND id IN (SELECT speech_id FROM yy_m3x_speech_identity WHERE account_id=?) "
            "AND NOT EXISTS(SELECT 1 FROM yy_outbox o WHERE o.payload_ref=yy_speeches.id AND o.state='claimed')",
            (now, account_id),
        )
        return revision

    @staticmethod
    def _link_audit(conn, action, audit, *, candidate_id=None, challenge_id=None):
        conn.execute(
            "INSERT INTO yy_person_link_audit(candidate_id,challenge_id,action,operator,source,verification_ref,at) "
            "VALUES(?,?,?,?,?,?,?)",
            (candidate_id, challenge_id, action, *audit),
        )

    @staticmethod
    def _has_links_schema(conn):
        return conn.execute(
            "SELECT 1 FROM sqlite_master WHERE name='yy_person_link_candidates' AND type='table'"
        ).fetchone() is not None

    def _reconcile_links(self, conn, account_id, audit):
        if not self._has_links_schema(conn):
            return
        for row in conn.execute(
            "SELECT c.id FROM yy_person_link_candidates c JOIN yy_person_accounts l ON l.id=c.left_id "
            "JOIN yy_person_accounts r ON r.id=c.right_id WHERE c.status='confirmed' "
            "AND (c.left_id=? OR c.right_id=?) AND (l.person_id IS NULL OR l.person_id IS NOT r.person_id)",
            (account_id, account_id),
        ).fetchall():
            conn.execute(
                "UPDATE yy_person_link_candidates SET status='revoked',revision=revision+1,updated_at=? WHERE id=?",
                (audit[-1], row["id"]),
            )
            self._link_audit(conn, "revoked", audit, candidate_id=row["id"])

    @staticmethod
    def _account(conn, account_id):
        row = conn.execute("SELECT * FROM yy_person_accounts WHERE id=?", (account_id,)).fetchone()
        if row is None:
            raise StoreError("UNTRUSTED_IDENTITY")
        return row

    def _bind_pair(self, conn, accounts, audit):
        assigned = {account["person_id"] for account in accounts if account["person_id"] is not None}
        if len(assigned) > 1:
            raise StoreError("PERSON_BINDING_CONFLICT")
        if assigned:
            person_id = assigned.pop()
        else:
            person_id = str(uuid4())
            conn.execute("INSERT INTO yy_persons VALUES(?,?)", (person_id, audit[-1]))
        for account in accounts:
            if account["person_id"] is None:
                self._change_binding(conn, account["id"], account, person_id, audit)
        return person_id

    def observe_account(self, *, evidence_id):
        """Find authorized, recently observed same-name accounts using accepted evidence."""
        self.repository.require_ready()
        if not self.links_enabled:
            return
        with self.repository.transaction() as conn:
            now = self.clock()
            row = conn.execute(
                "SELECT r.account_id,r.scope,e.occurred_at,o.display_name "
                "FROM yy_m3x_routes r JOIN yy_evidence e ON e.id=r.evidence_id AND e.scope=r.scope "
                "JOIN yy_message_observations o ON o.evidence_id=e.id "
                "WHERE e.id=? AND e.kind='message' AND e.status='active'",
                (evidence_id,),
            ).fetchone()
            if row is None or not self._can_view(row["scope"]):
                return
            nickname = _nickname_key(row["display_name"])
            observed_at = row["occurred_at"]
            cutoff = now - NICKNAME_WINDOW_MS
            if len(nickname) > 256 or not cutoff < observed_at <= now:
                return
            account_id, scope = row["account_id"], row["scope"]
            previous = conn.execute(
                "SELECT nickname_key FROM yy_person_nickname_observations WHERE account_id=? AND scope=?",
                (account_id, scope),
            ).fetchone()
            nickname_changed = previous is not None and previous["nickname_key"] != nickname
            changed = conn.execute(
                "INSERT INTO yy_person_nickname_observations VALUES(?,?,?,?,?) "
                "ON CONFLICT(account_id,scope) DO UPDATE SET evidence_id=excluded.evidence_id, "
                "nickname_key=excluded.nickname_key,observed_at=excluded.observed_at "
                "WHERE excluded.observed_at>observed_at OR (excluded.observed_at=observed_at AND "
                "(SELECT ingest_seq FROM yy_evidence WHERE id=excluded.evidence_id)>"
                "(SELECT ingest_seq FROM yy_evidence WHERE id=yy_person_nickname_observations.evidence_id))",
                (account_id, scope, evidence_id, nickname, observed_at),
            ).rowcount
            if not changed or not nickname:
                return
            this_account = self._account(conn, account_id)
            matches = conn.execute(
                "SELECT n.*, a.revision, a.person_id FROM yy_person_nickname_observations n "
                "JOIN yy_person_accounts a ON a.id=n.account_id JOIN yy_evidence e ON e.id=n.evidence_id "
                "WHERE n.nickname_key=? AND n.observed_at>? AND n.account_id!=? AND e.status='active' "
                "AND (a.platform_instance!=? OR a.application_id!=?) ORDER BY n.observed_at DESC,n.evidence_id",
                (nickname, cutoff, account_id, this_account["platform_instance"], this_account["application_id"]),
            )
            seen = set()
            for match in matches:
                other_id = match["account_id"]
                if other_id in seen or not self._can_view(match["scope"]):
                    continue
                if this_account["person_id"] is not None and this_account["person_id"] == match["person_id"]:
                    continue
                seen.add(other_id)
                self._suggest_nickname_link(
                    conn, now,
                    (account_id, this_account["revision"], scope, evidence_id, observed_at),
                    (other_id, match["revision"], match["scope"], match["evidence_id"], match["observed_at"]),
                    renamed_scope=scope if nickname_changed else None,
                )
                if len(seen) >= NICKNAME_MATCH_LIMIT:
                    break

    @staticmethod
    def _candidate_for_pair(conn, first, second):
        return conn.execute(
            "SELECT * FROM yy_person_link_candidates WHERE left_id=? AND right_id=?",
            sorted((first, second)),
        ).fetchone()

    def _candidate_valid(self, conn, candidate, now):
        if candidate["expires_at"] <= now:
            return False
        for side in ("left", "right"):
            if not self._can_view(candidate[f"{side}_scope"]):
                return False
            account = self._account(conn, candidate[f"{side}_id"])
            if account["revision"] != candidate[f"{side}_revision"]:
                return False
            latest = conn.execute(
                "SELECT n.nickname_key,m.display_name FROM yy_person_nickname_observations n "
                "JOIN yy_evidence current ON current.id=n.evidence_id AND current.status='active' "
                "JOIN yy_evidence original ON original.id=? AND original.status='active' "
                "JOIN yy_message_observations m ON m.evidence_id=original.id "
                "WHERE n.account_id=? AND n.scope=?",
                (candidate[f"{side}_evidence_id"], account["id"], candidate[f"{side}_scope"]),
            ).fetchone()
            if latest is None or latest["nickname_key"] != _nickname_key(latest["display_name"]):
                return False
        return True

    def _suggest_nickname_link(self, conn, now, first, second, *, renamed_scope):
        left, right = sorted((first, second))
        existing = self._candidate_for_pair(conn, left[0], right[0])
        if existing is not None:
            if existing["status"] != "pending":
                return
            side = "left" if first[0] == left[0] else "right"
            if existing[f"{side}_scope"] != renamed_scope and self._candidate_valid(conn, existing, now):
                return
        observed_at = max(left[4], right[4])
        expires_at = min(left[4], right[4]) + NICKNAME_WINDOW_MS
        if existing is None:
            conn.execute(
                "INSERT INTO yy_person_link_candidates VALUES(?,?,?,?,?,?,?,?,?,'same_nickname','pending',1,NULL,NULL,?,?,?)",
                (str(uuid4()), left[0], right[0], left[1], right[1], left[2], right[2], left[3], right[3],
                 observed_at, expires_at, now),
            )
        else:
            conn.execute(
                "UPDATE yy_person_link_candidates SET left_revision=?,right_revision=?,left_scope=?,right_scope=?, "
                "left_evidence_id=?,right_evidence_id=?,observed_at=?,expires_at=?,revision=revision+1,updated_at=? WHERE id=?",
                (left[1], right[1], left[2], right[2], left[3], right[3], observed_at, expires_at, now, existing["id"]),
            )

    def _candidate_scopes_allowed(self, candidate):
        return self._can_view(candidate["left_scope"]) and self._can_view(candidate["right_scope"])

    @staticmethod
    def account_scope_nicknames(conn, account_id: str) -> list[dict]:
        """Return per-scope active nicknames for one account, newest observation first."""
        rows: dict[str, dict] = {}
        has_nick_table = bool(
            conn.execute(
                "SELECT 1 FROM sqlite_master WHERE type='table' AND name='yy_person_nickname_observations'"
            ).fetchone()
        )
        if has_nick_table:
            for row in conn.execute(
                "SELECT n.scope, n.evidence_id, n.observed_at, m.display_name "
                "FROM yy_person_nickname_observations n "
                "JOIN yy_evidence e ON e.id=n.evidence_id AND e.status='active' "
                "LEFT JOIN yy_message_observations m ON m.evidence_id=e.id "
                "WHERE n.account_id=? ORDER BY n.observed_at DESC, n.scope",
                (account_id,),
            ).fetchall():
                if row["display_name"]:
                    rows[row["scope"]] = {
                        "scope": row["scope"],
                        "display_name": row["display_name"],
                        "observed_at": row["observed_at"],
                        "evidence_id": row["evidence_id"],
                    }
        for row in conn.execute(
            "SELECT r.scope, e.id AS evidence_id, e.occurred_at, m.display_name "
            "FROM yy_m3x_routes r "
            "JOIN yy_evidence e ON e.id=r.evidence_id AND e.scope=r.scope AND e.status='active' "
            "JOIN yy_message_observations m ON m.evidence_id=e.id "
            "WHERE r.account_id=? AND m.display_name IS NOT NULL AND m.display_name!='' "
            "ORDER BY e.occurred_at DESC, e.ingest_seq DESC",
            (account_id,),
        ).fetchall():
            if row["scope"] not in rows:
                rows[row["scope"]] = {
                    "scope": row["scope"],
                    "display_name": row["display_name"],
                    "observed_at": row["occurred_at"],
                    "evidence_id": row["evidence_id"],
                }
        return sorted(rows.values(), key=lambda item: (-int(item["observed_at"] or 0), item["scope"]))

    def list_link_candidates(self, *, capability, limit=30):
        self._require_admin(capability)
        if type(limit) is not int or not 1 <= limit <= 100:
            raise StoreError("INVALID_INPUT")
        if not self.links_enabled:
            return []
        self.repository.require_ready()
        conn = self.repository.connection
        now = self.clock()
        result = []
        for candidate in conn.execute(
            "SELECT * FROM yy_person_link_candidates "
            "ORDER BY (status='pending' AND expires_at>?) DESC,updated_at DESC,id",
            (now,),
        ):
            if not self._candidate_scopes_allowed(candidate):
                continue
            item = dict(candidate)
            if item["status"] == "pending" and not self._candidate_valid(conn, candidate, now):
                item["status"] = "expired"
            accounts = []
            for side in ("left", "right"):
                account = dict(self._account(conn, item[f"{side}_id"]))
                observation = conn.execute(
                    "SELECT o.display_name,e.occurred_at FROM yy_evidence e "
                    "JOIN yy_message_observations o ON o.evidence_id=e.id WHERE e.id=? AND e.status='active'",
                    (item[f"{side}_evidence_id"],),
                ).fetchone()
                account["display_name"] = observation["display_name"] if observation else None
                account["last_seen_at"] = observation["occurred_at"] if observation else None
                account["scope_nicknames"] = self.account_scope_nicknames(conn, account["id"])
                if observation is None:
                    item[f"{side}_evidence_id"] = None
                accounts.append(account)
            item["accounts"] = accounts
            item["reason_label"] = (
                "疑似同一人 · 昵称相同" if item.get("reason") == "same_nickname" else "本人双账号证明"
            )
            owners = {account["person_id"] for account in accounts if account["person_id"] is not None}
            item["binding_conflict"] = len(owners) > 1
            if item["status"] == "confirmed" and len(owners) == 1:
                item["person_id"] = next(iter(owners))
            item["review"] = None
            review = conn.execute(
                "SELECT action,operator,source,verification_ref,at FROM yy_person_link_audit "
                "WHERE candidate_id=? ORDER BY id DESC LIMIT 1",
                (item["id"],),
            ).fetchone()
            if review is not None:
                item["review"] = dict(review)
            result.append(item)
            if len(result) == limit:
                break
        # A stale candidate can still precede a recent terminal result in storage.
        result.sort(key=lambda item: (item["status"] != "pending", -item["updated_at"], item["id"]))
        return result

    @staticmethod
    def _expect_candidate(conn, candidate_id, expected_revision):
        if not _identifier(candidate_id) or type(expected_revision) is not int or expected_revision < 1:
            raise StoreError("INVALID_INPUT")
        candidate = conn.execute(
            "SELECT * FROM yy_person_link_candidates WHERE id=?", (candidate_id,)
        ).fetchone()
        if candidate is None:
            raise StoreError("LINK_CANDIDATE_NOT_FOUND")
        if candidate["revision"] != expected_revision:
            raise StoreError("REVISION_CONFLICT")
        return candidate

    def review_link_candidate(
        self, *, capability, command_id, candidate_id, expected_revision, approve,
        operator, source, verification_ref,
    ):
        """A dashboard or authenticated administrator may approve or reject a candidate."""
        self.repository.require_ready()
        self._authorize(capability, operator, source, verification_ref)
        if type(approve) is not bool:
            raise StoreError("INVALID_INPUT")
        payload = {
            "operation": "review-link-candidate", "candidate_id": candidate_id,
            "expected_revision": expected_revision, "approve": approve, "operator": operator,
            "source": source, "verification_ref": verification_ref,
        }

        def apply(conn):
            candidate = self._expect_candidate(conn, candidate_id, expected_revision)
            if not self._candidate_scopes_allowed(candidate):
                raise StoreError("SCOPE_DENIED")
            if candidate["status"] != "pending":
                raise StoreError("LINK_CANDIDATE_CLOSED")
            now = self.clock()
            if not self._candidate_valid(conn, candidate, now):
                raise StoreError("LINK_CANDIDATE_EXPIRED")
            audit = (operator, source, verification_ref, now)
            person_id = None
            if approve:
                accounts = [self._account(conn, candidate[side]) for side in ("left_id", "right_id")]
                person_id = self._bind_pair(conn, accounts, audit)
            status = "confirmed" if approve else "rejected"
            self._record_candidate_review(conn, candidate_id, status, person_id, audit)
            return {"candidate_id": candidate_id, "status": status,
                    "revision": expected_revision + 1, "person_id": person_id}

        return self.repository.command(command_id, payload, apply)

    def _record_candidate_review(self, conn, candidate_id, status, person_id, audit, *, challenge_id=None):
        conn.execute(
            "UPDATE yy_person_link_candidates SET status=?,person_id=?,confirmation_source=?, "
            "revision=revision+1,updated_at=? WHERE id=?",
            (status, person_id, audit[1] if status == "confirmed" else None, audit[-1], candidate_id),
        )
        self._link_audit(conn, status, audit, candidate_id=candidate_id, challenge_id=challenge_id)

    def revoke_link_candidate(
        self, *, capability, command_id, candidate_id, expected_revision, account_id,
        operator, source, verification_ref,
    ):
        """Detach the explicitly selected account and revoke all affected pair links."""
        self.repository.require_ready()
        self._authorize(capability, operator, source, verification_ref)
        if not _identifier(account_id):
            raise StoreError("INVALID_INPUT")
        payload = {
            "operation": "revoke-link-candidate", "candidate_id": candidate_id,
            "expected_revision": expected_revision, "account_id": account_id,
            "operator": operator, "source": source, "verification_ref": verification_ref,
        }

        def apply(conn):
            candidate = self._expect_candidate(conn, candidate_id, expected_revision)
            if candidate["status"] != "confirmed":
                raise StoreError("LINK_CANDIDATE_CLOSED")
            if account_id not in (candidate["left_id"], candidate["right_id"]):
                raise StoreError("INVALID_INPUT")
            account = self._account(conn, account_id)
            peer_id = candidate["right_id"] if account_id == candidate["left_id"] else candidate["left_id"]
            if account["person_id"] is None or account["person_id"] != self._account(conn, peer_id)["person_id"]:
                raise StoreError("PERSON_BINDING_CONFLICT")
            audit = (operator, source, verification_ref, self.clock())
            account_revision = self._change_binding(conn, account_id, account, None, audit)
            self._reconcile_links(conn, account_id, audit)
            return {"candidate_id": candidate_id, "status": "revoked", "revision": expected_revision + 1,
                    "account_id": account_id, "account_revision": account_revision}

        return self.repository.command(command_id, payload, apply)

    @staticmethod
    def _private_scope(key):
        if not isinstance(key, AccountKey) or key.subject_scope or key.subject_type not in ("user", "user_openid"):
            raise StoreError("UNTRUSTED_IDENTITY")
        return str(ScopeKey(key.platform_instance, key.application_id, "private", key.external_id))

    def _require_private_scope(self, key, scope):
        if scope != self._private_scope(key) or not self._can_view(scope):
            raise StoreError("SCOPE_DENIED")

    @staticmethod
    def _private_route_exists(conn, account_id, scope):
        return conn.execute(
            "SELECT 1 FROM yy_m3x_routes r JOIN yy_evidence e ON e.id=r.evidence_id AND e.scope=r.scope "
            "WHERE r.account_id=? AND r.scope=? AND e.kind='message' AND e.status='active' LIMIT 1",
            (account_id, scope),
        ).fetchone() is not None

    @staticmethod
    def _require_compatible_pair(first, second):
        if first["id"] == second["id"]:
            raise StoreError("INVALID_INPUT")
        if first["person_id"] is not None and second["person_id"] is not None:
            if first["person_id"] != second["person_id"]:
                raise StoreError("PERSON_BINDING_CONFLICT")
            raise StoreError("LINK_ALREADY_CONFIRMED")

    def begin_account_link(self, *, key, scope, target_key):
        """Issue a one-time proof for a known private target from an authorized private event."""
        self.repository.require_ready()
        self._require_private_scope(key, scope)
        target_scope = self._private_scope(target_key)
        with self.repository.transaction() as conn:
            if not self._can_view(target_scope):
                raise StoreError("SCOPE_DENIED")
            target = self._find_account(conn, target_key)
            if target is None or not self._private_route_exists(conn, target["id"], target_scope):
                raise StoreError("LINK_TARGET_UNKNOWN")
            initiator = self._ensure_account(conn, key)
            self._require_compatible_pair(initiator, target)
            now = self.clock()
            candidate = self._candidate_for_pair(conn, initiator["id"], target["id"])
            candidate_id = candidate["id"] if candidate else None
            candidate_revision = candidate["revision"] if candidate else None
            pair = sorted((initiator["id"], target["id"]))
            live = conn.execute(
                "SELECT id,initiator_id,expires_at FROM yy_person_link_challenges "
                "WHERE status IN ('issued','submitted') AND min(initiator_id,target_id)=? AND max(initiator_id,target_id)=?",
                pair,
            ).fetchone()
            if live is not None:
                if live["expires_at"] > now:
                    raise StoreError("LINK_CHALLENGE_ACTIVE")
                conn.execute(
                    "UPDATE yy_person_link_challenges SET status='expired',code_digest=NULL,updated_at=? WHERE id=?",
                    (now, live["id"]),
                )
                self._link_audit(conn, "expired", (live["initiator_id"], SELF_PROOF_SOURCE, live["id"], now),
                                 challenge_id=live["id"])
            challenge_id = str(uuid4())
            code = secrets.token_urlsafe(16)
            expires_at = now + LINK_CHALLENGE_TTL_MS
            conn.execute(
                "INSERT INTO yy_person_link_challenges VALUES(?,?,?,?,?,?,?,?,'issued',?,?,?,?)",
                (challenge_id, initiator["id"], target["id"], initiator["revision"], target["revision"],
                 scope, target_scope, self._code_digest(challenge_id, code), expires_at, now, candidate_id,
                 candidate_revision),
            )
            self._link_audit(conn, "issued", (initiator["id"], SELF_PROOF_SOURCE, challenge_id, now),
                             challenge_id=challenge_id)
            return {"challenge_id": challenge_id, "code": code, "expires_at": expires_at}

    @staticmethod
    def _code_digest(challenge_id, code):
        return hashlib.sha256(f"{challenge_id}:{code}".encode("ascii")).hexdigest()

    def _check_challenge(self, conn, key, scope, challenge_id, *, actor, status, now):
        if not _identifier(challenge_id):
            raise StoreError("INVALID_INPUT")
        self._require_private_scope(key, scope)
        caller = self._find_account(conn, key)
        challenge = conn.execute(
            "SELECT * FROM yy_person_link_challenges WHERE id=?", (challenge_id,)
        ).fetchone()
        if (challenge is None or caller is None or caller["id"] != challenge[f"{actor}_id"]
                or scope != challenge[f"{actor}_scope"]):
            raise StoreError("LINK_CHALLENGE_NOT_FOUND")
        if challenge["expires_at"] <= now:
            raise StoreError("LINK_CHALLENGE_EXPIRED")
        if challenge["status"] != status:
            raise StoreError("LINK_CHALLENGE_STATE")
        for side in ("initiator", "target"):
            if not self._can_view(challenge[f"{side}_scope"]):
                raise StoreError("SCOPE_DENIED")
        initiator, target = [self._account(conn, challenge[f"{side}_id"]) for side in ("initiator", "target")]
        if (initiator["revision"] != challenge["initiator_revision"]
                or target["revision"] != challenge["target_revision"]):
            raise StoreError("REVISION_CONFLICT")
        if not self._private_route_exists(conn, target["id"], challenge["target_scope"]):
            raise StoreError("LINK_TARGET_UNKNOWN")
        candidate = self._candidate_for_pair(conn, initiator["id"], target["id"])
        if candidate is None:
            if challenge["candidate_id"] is not None:
                raise StoreError("REVISION_CONFLICT")
        elif (candidate["id"], candidate["revision"]) != (challenge["candidate_id"], challenge["candidate_revision"]):
            if challenge["candidate_id"] is not None or candidate["status"] != "pending":
                raise StoreError("REVISION_CONFLICT")
        return challenge, initiator, target, candidate

    def submit_account_link(self, *, key, scope, challenge_id, code):
        """Accept the private target's active, one-time submission."""
        self.repository.require_ready()
        if not isinstance(code, str) or re.fullmatch(r"[A-Za-z0-9_-]{22}", code) is None:
            raise StoreError("LINK_CODE_INVALID")
        with self.repository.transaction() as conn:
            now = self.clock()
            challenge, _, target, _ = self._check_challenge(
                conn, key, scope, challenge_id, actor="target", status="issued", now=now,
            )
            if not secrets.compare_digest(self._code_digest(challenge_id, code), challenge["code_digest"]):
                raise StoreError("LINK_CODE_INVALID")
            conn.execute(
                "UPDATE yy_person_link_challenges SET status='submitted',code_digest=NULL,updated_at=? WHERE id=?",
                (now, challenge_id),
            )
            self._link_audit(conn, "submitted", (target["id"], SELF_PROOF_SOURCE, challenge_id, now),
                             challenge_id=challenge_id)
            return {"challenge_id": challenge_id, "status": "submitted"}

    def confirm_account_link(self, *, key, scope, challenge_id):
        """Record the initiator's final consent and bind both accounts atomically."""
        self.repository.require_ready()
        with self.repository.transaction() as conn:
            now = self.clock()
            challenge, initiator, target, candidate = self._check_challenge(
                conn, key, scope, challenge_id, actor="initiator", status="submitted", now=now,
            )
            self._require_compatible_pair(initiator, target)
            audit = (initiator["id"], SELF_PROOF_SOURCE, challenge_id, now)
            person_id = self._bind_pair(conn, (initiator, target), audit)
            left, right = sorted((
                (initiator["id"], self._account(conn, initiator["id"])["revision"], challenge["initiator_scope"]),
                (target["id"], self._account(conn, target["id"])["revision"], challenge["target_scope"]),
            ))
            candidate_id = candidate["id"] if candidate else str(uuid4())
            if candidate is None:
                conn.execute(
                    "INSERT INTO yy_person_link_candidates "
                    "VALUES(?,?,?,?,?,?,?,NULL,NULL,'account_control','confirmed',1,?,?,?,?,?)",
                    (candidate_id, left[0], right[0], left[1], right[1], left[2], right[2],
                     person_id, SELF_PROOF_SOURCE, now, challenge["expires_at"], now),
                )
                self._link_audit(conn, "confirmed", audit, candidate_id=candidate_id, challenge_id=challenge_id)
                revision = 1
            else:
                conn.execute(
                    "UPDATE yy_person_link_candidates SET left_revision=?,right_revision=?,left_scope=?,right_scope=?, "
                    "left_evidence_id=NULL,right_evidence_id=NULL,reason='account_control',observed_at=?,expires_at=? "
                    "WHERE id=?",
                    (left[1], right[1], left[2], right[2], now, challenge["expires_at"], candidate_id),
                )
                self._record_candidate_review(conn, candidate_id, "confirmed", person_id, audit, challenge_id=challenge_id)
                revision = candidate["revision"] + 1
            conn.execute(
                "UPDATE yy_person_link_challenges SET status='confirmed',updated_at=?,candidate_id=? WHERE id=?",
                (now, candidate_id, challenge_id),
            )
            return {"challenge_id": challenge_id, "status": "confirmed", "person_id": person_id,
                    "candidate_id": candidate_id, "revision": revision}

    @staticmethod
    def _link_binding_origins(conn, person_id):
        """Map the latest assignment behind each merge to its candidate, if any."""
        return {
            row["account_id"]: row["candidate_id"]
            for row in conn.execute(
                "WITH actions AS ("
                " SELECT b.account_id,a.action,a.candidate_id,"
                " row_number() OVER (PARTITION BY b.account_id ORDER BY b.revision DESC,a.id DESC) AS latest"
                " FROM yy_person_accounts p JOIN yy_person_binding_audit b ON b.account_id=p.id"
                " LEFT JOIN yy_person_link_audit a ON a.action IN ('confirmed','merged')"
                " AND (a.operator,a.source,a.verification_ref,a.at)=(b.operator,b.source,b.verification_ref,b.at)"
                " AND EXISTS (SELECT 1 FROM yy_person_link_candidates c WHERE c.id=a.candidate_id"
                "             AND b.account_id IN (c.left_id,c.right_id))"
                " WHERE p.person_id=? AND a.action IS NOT 'merged'"
                ") SELECT account_id,candidate_id FROM actions WHERE latest=1",
                (person_id,),
            )
        }

    def require_link_access(self, conn, first_account_id, second_account_id, person_id):
        """Recheck the binding paths and their evidence on the caller's connection."""
        if person_id is None:
            raise StoreError("IDENTITY_STALE")
        members = {
            row["id"] for row in conn.execute("SELECT id FROM yy_person_accounts WHERE person_id=?", (person_id,))
        }
        if not {first_account_id, second_account_id} <= members:
            raise StoreError("IDENTITY_STALE")
        if first_account_id == second_account_id or not self._has_links_schema(conn):
            return

        # Independently assigned accounts share the administrator's person record.
        origins = self._link_binding_origins(conn, person_id)
        manual = {account_id for account_id in members if origins.get(account_id) is None}
        if {first_account_id, second_account_id} <= manual:
            return
        neighbors = {account_id: set() for account_id in members}
        neighbors[None] = manual
        for account_id in manual:
            neighbors[account_id].add(None)
        for link in conn.execute(
            "SELECT c.*,l.id AS left_active,r.id AS right_active FROM yy_person_link_candidates c "
            "LEFT JOIN yy_evidence l ON l.id=c.left_evidence_id AND l.scope=c.left_scope AND l.status='active' "
            "LEFT JOIN yy_evidence r ON r.id=c.right_evidence_id AND r.scope=c.right_scope AND r.status='active' "
            "WHERE c.person_id=? AND c.status='confirmed'",
            (person_id,),
        ):
            left, right = link["left_id"], link["right_id"]
            if not {left, right} <= members or not self._candidate_scopes_allowed(link):
                continue
            if link["reason"] == "same_nickname" and (link["left_active"] is None or link["right_active"] is None):
                continue
            neighbors[left].add(right)
            neighbors[right].add(left)
            if origins.get(left) == origins.get(right) == link["id"]:
                # This verified pair established the person record that the administrator can also use.
                neighbors[left].add(None)
                neighbors[None].add(left)

        reachable = {first_account_id}
        pending = [first_account_id]
        while pending:
            account_id = pending.pop()
            if account_id == second_account_id:
                return
            unseen = neighbors[account_id] - reachable
            reachable.update(unseen)
            pending.extend(unseen)
        raise StoreError("IDENTITY_STALE")

    def snapshot(self, account_id):
        row = self.repository.connection.execute(
            "SELECT id,revision,person_id FROM yy_person_accounts WHERE id=?",
            (account_id,),
        ).fetchone()
        if row is None:
            raise StoreError("UNTRUSTED_IDENTITY")
        return dict(row)

    def validate(self, account_id, revision, person_id):
        current = self.snapshot(account_id)
        if current["revision"] != revision or current["person_id"] != person_id:
            raise StoreError("IDENTITY_STALE")
