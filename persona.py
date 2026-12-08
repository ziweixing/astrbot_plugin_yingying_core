"""Read bounded audience-specific persona projections; never rewrite identity."""

import re
import time
from collections.abc import Mapping

from .audience_sharing import abstract_cross_scope_mood, mentioned_bvids
from .contracts import Actor
from .store import Repository


class Persona:
    """Project explicit relationships and source-backed dynamic self notes.

    Args:
        repository: Unified state.
        relationship_bindings: User-confirmed (scope, actor key) mappings.
    """

    def __init__(
        self,
        repository: Repository,
        *,
        relationship_bindings: Mapping | None = None,
        clock=None,
    ):
        self.repository = repository
        self.clock = clock or (lambda: time.time_ns() // 1000000)
        self.relationship_bindings = dict(relationship_bindings or {})

    def cards(
        self,
        *,
        scope: str,
        actor: Actor,
        topic: str,
        strict_audience: bool = False,
        include_preferences: bool = False,
        skip_expired_open_loops: bool = False,
    ) -> list[dict]:
        """Read only relevant cards with complete, current scoped provenance.

        Args:
            scope: Trusted recipient scope.
            actor: Trusted adapter identity; display names are never consulted.
            topic: Current topic used for self-note relevance.

        Returns:
            Relationship and self cards. Role/KB cards remain disabled until T13.
        """
        self.repository.require_ready()
        cards = []
        binding = (
            self.relationship_bindings.get((scope, actor.key))
            if actor.kind == "member"
            else None
        )
        if binding:
            cards.append(
                {"kind": "relationship", "text": str(binding)[:240], "evidence_ids": []}
            )
        terms = re.findall(r"\w+", topic.lower())
        for phrase in re.findall(r"[\u3400-\u9fff]+", topic):
            terms.extend(phrase[n : n + 2] for n in range(len(phrase) - 1))
        video_ids = mentioned_bvids(topic)
        reflections = self.repository.connection.execute(
            "SELECT p.*,d.category,d.topic_key,d.expires_at FROM yy_projections p JOIN yy_reflection_details d ON d.projection_id=p.id WHERE p.status='active' AND (d.expires_at IS NULL OR d.expires_at>?) ORDER BY p.updated_at DESC,p.rowid DESC LIMIT 24",
            (self.clock(),),
        ).fetchall()
        from .memory.reflection import reflection_roots
        from .contracts import EvidenceRef
        from .store import StoreError

        seen_reflections = set()
        for row in reflections:
            key = (
                row["category"],
                row["topic_key"] if row["category"] != "mood" else "",
            )
            if key in seen_reflections:
                continue
            video_scope = row["category"] == "experience" and row["scope"].startswith("bilibili/")
            if video_scope and scope != row["scope"] and video_ids != {row["scope"].rsplit("/", 1)[-1]}:
                continue
            if row["category"] != "mood" and not any(
                term in (row["topic_key"] + row["text"]).lower() for term in terms
            ):
                continue
            ref = EvidenceRef(id=row["id"], revision=row["revision"])
            try:
                roots = reflection_roots(
                    self.repository.connection, (ref,), now=self.clock()
                )
            except StoreError:
                continue
            root_scopes = {
                self.repository.connection.execute(
                    "SELECT scope FROM yy_evidence WHERE id=?",
                    (identity,),
                ).fetchone()[0]
                for identity in roots
            }
            if video_scope and root_scopes not in ({scope}, {row["scope"]}):
                continue
            seen_reflections.add(key)
            fading = (
                row["expires_at"] is not None
                and row["expires_at"] - self.clock() <= 10800000
            )
            cross_scope = root_scopes != {scope}
            if strict_audience and cross_scope:
                if row["category"] == "view":
                    continue
                if row["category"] == "experience" and not all(
                    s.startswith("bilibili/") for s in root_scopes
                ):
                    continue
                if row["category"] == "mood":
                    cards.append(
                        {
                            "kind": "reflection",
                            "text": "短期心情："
                            + abstract_cross_scope_mood(row["text"], fading=fading),
                            "evidence_ids": sorted(roots),
                            "reflection_ref": ref,
                            "source_scope": "",
                            "abstract_mood": True,
                        }
                    )
                    continue
            prefix = (
                "短期心情（有余韵，正逐渐回稳）"
                if row["category"] == "mood" and fading
                else "短期心情"
                if row["category"] == "mood"
                else "平台经历"
                if row["category"] == "experience"
                else "可修正的看法"
            )
            cards.append(
                {
                    "kind": "reflection",
                    "text": prefix + "：" + row["text"],
                    "evidence_ids": sorted(roots),
                    "reflection_ref": ref,
                    "source_scope": ", ".join(sorted(root_scopes)),
                }
            )
        rows = self.repository.connection.execute(
            "SELECT * FROM yy_projections WHERE scope=? AND visibility='scope' AND status='active' "
            "AND ((kind='relationship' AND subject_id=?) OR (kind='self' AND subject_id='yingying')) "
            "ORDER BY source_revision DESC,id LIMIT 24",
            (scope, actor.key),
        ).fetchall()
        seen_kinds = set()
        has_lc = skip_expired_open_loops and bool(
            self.repository.connection.execute(
                "SELECT 1 FROM sqlite_master WHERE type='table' AND name='yy_claim_lifecycle'"
            ).fetchone()
        )
        for row in rows:
            if row["kind"] in seen_kinds:
                continue
            if row["kind"] == "self" and not any(
                term in row["text"].lower() for term in terms
            ):
                continue
            if has_lc and self.repository.connection.execute(
                "SELECT 1 FROM yy_projection_dependencies d "
                "JOIN yy_claim_lifecycle lc ON lc.claim_id=d.source_id "
                "WHERE d.projection_id=? AND d.source_kind='claim' "
                "AND lc.open_loop=1 AND lc.resolved_at IS NULL AND lc.expires_at IS NOT NULL AND lc.expires_at<=?",
                (row["id"], self.clock()),
            ).fetchone():
                continue
            roots = self._roots(row["id"], scope=scope, seen=set())
            if not roots:
                continue
            seen_kinds.add(row["kind"])
            cards.append(
                {
                    "kind": row["kind"],
                    "text": row["text"],
                    "evidence_ids": sorted(roots),
                }
            )
        if include_preferences and terms:
            from .autonomous_interest import (
                current_cutoff_seq,
                evaluate_preference_support,
                has_interest_stage_c_tables,
            )

            conn = self.repository.connection
            if has_interest_stage_c_tables(conn):
                cutoff = current_cutoff_seq(conn)
                pref_rows = conn.execute(
                    "SELECT p.id,p.revision,p.topic_key,p.statement FROM yy_interest_preferences p "
                    "WHERE p.scope=? AND p.status='active' "
                    "AND NOT EXISTS (SELECT 1 FROM yy_interest_preference_supports s "
                    "JOIN yy_work_versions w ON w.evidence_id=s.evidence_id WHERE s.preference_id=p.id) "
                    "ORDER BY p.updated_at DESC,p.id DESC LIMIT 6",
                    (scope,),
                ).fetchall()
                added_prefs = 0
                for prow in pref_rows:
                    if added_prefs >= 2:
                        break
                    haystack = (prow["topic_key"] + prow["statement"]).lower()
                    if not any(term in haystack for term in terms):
                        continue
                    support_pairs = conn.execute(
                        "SELECT revisit_id,evidence_id,origin_source_key FROM yy_interest_preference_supports WHERE preference_id=?",
                        (prow["id"],),
                    ).fetchall()
                    rev_ids = list(dict.fromkeys(r["revisit_id"] for r in support_pairs))
                    stored_keys = {
                        (r["revisit_id"], r["evidence_id"]): r["origin_source_key"]
                        for r in support_pairs
                    }
                    eval_res = evaluate_preference_support(
                        conn,
                        scope=scope,
                        revisit_ids=rev_ids,
                        cutoff=cutoff,
                        stored_origin_keys=stored_keys,
                    )
                    if not eval_res["eligible_for_active"]:
                        continue
                    ev_ids = sorted({row[1] for row in eval_res["support_rows"]})
                    if not ev_ids:
                        continue
                    cards.append(
                        {
                            "kind": "preference",
                            "text": "长期偏好（有来由且可随新经历修订，不是固定规则）："
                            + prow["statement"],
                            "evidence_ids": ev_ids,
                            "preference_ref": EvidenceRef(
                                id=prow["id"], revision=int(prow["revision"])
                            ),
                        }
                    )
                    added_prefs += 1
        return cards

    def _roots(
        self, projection_id: str, *, scope: str, seen: set[str]
    ) -> set[str] | None:
        """Resolve a bounded dependency graph; unknown or stale edges fail closed.

        Args:
            projection_id: Scoped derived artifact.
            scope: Audience applied to every dependency.
            seen: Path-local cycle and recursion guard.

        Returns:
            Root evidence IDs, or None when provenance is invalid.
        """
        if projection_id in seen or len(seen) >= 8:
            return None
        seen = seen | {projection_id}
        roots = set()
        edges = self.repository.connection.execute(
            "SELECT * FROM yy_projection_dependencies WHERE projection_id=?",
            (projection_id,),
        ).fetchall()
        if not edges:
            return None
        for edge in edges:
            kind, identity, revision = (
                edge["source_kind"],
                edge["source_id"],
                edge["source_revision"],
            )
            if kind == "evidence":
                row = self.repository.connection.execute(
                    "SELECT id FROM yy_evidence e WHERE id=? AND scope=? AND revision=? AND status='active' "
                    "AND NOT EXISTS (SELECT 1 FROM yy_work_versions w WHERE w.evidence_id=e.id)",
                    (identity, scope, revision),
                ).fetchone()
                if row is None:
                    return None
                roots.add(identity)
            elif kind == "claim":
                row = self.repository.connection.execute(
                    "SELECT id FROM yy_claims WHERE id=? AND scope=? AND revision=? AND status IN ('active','disputed')",
                    (identity, scope, revision),
                ).fetchone()
                refs = self.repository.connection.execute(
                    "SELECT e.id,e.scope,e.status FROM yy_evidence_links l LEFT JOIN yy_evidence e ON e.id=l.evidence_id WHERE l.owner_kind='claim' AND l.owner_id=?",
                    (identity,),
                ).fetchall()
                if (
                    row is None
                    or not refs
                    or any(
                        ref["scope"] != scope or ref["status"] != "active"
                        for ref in refs
                    )
                ):
                    return None
                roots.update(ref["id"] for ref in refs)
            elif kind == "projection":
                row = self.repository.connection.execute(
                    "SELECT id FROM yy_projections WHERE id=? AND scope=? AND visibility='scope' AND revision=? AND status='active'",
                    (identity, scope, revision),
                ).fetchone()
                nested = self._roots(identity, scope=scope, seen=seen) if row else None
                if not nested:
                    return None
                roots.update(nested)
            else:
                return None
        return roots
