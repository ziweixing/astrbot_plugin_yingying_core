"""Prompt-safe progressive <person_memory> card and bounded group-speaker hints."""

from __future__ import annotations

import re

_CONTROL_RE = re.compile(r"[\x00-\x1f\x7f]")
_TOPIC_RE = re.compile(r"[\u3400-\u9fff]{2}|[A-Za-z0-9_-]{2,24}")


def sanitize_card_text(text: str) -> str:
    """Prevent prompt XML/tag breakout and control characters inside person cards."""
    cleaned = _CONTROL_RE.sub(" ", str(text or ""))
    cleaned = cleaned.replace("<", "＜").replace(">", "＞")
    return re.sub(r"\s+", " ", cleaned).strip()


def _topic_terms(text: str) -> set[str]:
    terms: set[str] = set()
    raw = str(text or "")
    for token in re.findall(r"[A-Za-z0-9_-]{2,24}", raw.lower()):
        terms.add(token)
    for phrase in re.findall(r"[\u3400-\u9fff]+", raw):
        if len(phrase) >= 2:
            for idx in range(len(phrase) - 1):
                terms.add(phrase[idx : idx + 2])
    return terms


def _speaker_relevance(speaker: dict, topic_terms: set[str]) -> tuple[int, int]:
    if not topic_terms:
        return (0, int(speaker.get("last_seen_at") or 0))
    haystack_parts: list[str] = []
    obs = speaker.get("group_observation")
    if isinstance(obs, dict):
        haystack_parts.append(str(obs.get("summary") or ""))
        haystack_parts.extend(str(t) for t in (obs.get("topics") or ()))
    for claim in speaker.get("claims") or ():
        haystack_parts.append(str(claim.get("aspect") or ""))
        haystack_parts.append(str(claim.get("value") or ""))
    candidate_terms = _topic_terms(" ".join(haystack_parts))
    overlap = len(topic_terms & candidate_terms)
    return (overlap, int(speaker.get("last_seen_at") or 0))


def build_person_card(
    *,
    speaker_label: str,
    band_label: str,
    claims: list[dict],
    max_facts: int = 5,
    max_chars: int = 480,
    group_observation: dict | None = None,
    impressions: list[dict] | tuple[dict, ...] | None = None,
    has_direct_interaction: bool | None = None,
) -> tuple[str, list[str], list[dict]]:
    """Format a progressive <person_memory> card distinguishing facts, observations, and tentative views."""
    safe_speaker = sanitize_card_text(speaker_label or "对方")[:48]
    safe_band = sanitize_card_text(band_label or "略有印象")[:24]
    header = f"<person_memory>\n对象：{safe_speaker}（关系印象：{safe_band}）"
    footer = "\n</person_memory>"

    facts: list[tuple[str, str, dict]] = []
    inferred_views: list[tuple[str, str, dict]] = []
    seen_facts: set[tuple[str, str]] = set()
    for claim in claims or ():
        aspect = sanitize_card_text(claim.get("aspect", ""))[:32]
        value = sanitize_card_text(claim.get("value", ""))[:96]
        if not aspect or not value:
            continue
        fact_key = (aspect, value)
        if fact_key in seen_facts:
            continue
        seen_facts.add(fact_key)
        epistemic = str(claim.get("epistemic") or "reported")
        if epistemic in ("inferred", "derived"):
            inferred_views.append((aspect, value, claim))
        else:
            facts.append((aspect, value, claim))

    sections: list[str] = []
    roots: set[str] = set()
    grants: list[dict] = []
    total_len = len(header) + len(footer)

    def _add_roots_and_grant(src_ids, grant=None) -> None:
        for rid in src_ids or ():
            if rid:
                roots.add(str(rid))
        if grant is not None:
            grants.append(grant)

    # 1. Authorized facts
    fact_lines: list[str] = []
    for aspect, value, claim in facts:
        if len(fact_lines) >= max_facts:
            break
        line = f"\n- {aspect}：{value}"
        prefix = "\n已知事实：" if not fact_lines else ""
        if total_len + len(prefix) + len(line) > max_chars and (sections or fact_lines):
            break
        if prefix:
            total_len += len(prefix)
        fact_lines.append(line)
        total_len += len(line)
        _add_roots_and_grant(claim.get("root_evidence_refs"), claim.get("authorization"))
    if fact_lines:
        sections.append("\n已知事实：" + "".join(fact_lines))

    # 2. Scoped group observation (available even for overheard-only members)
    if isinstance(group_observation, dict):
        obs_summary = sanitize_card_text(group_observation.get("summary") or "")[:120]
        obs_sources = tuple(group_observation.get("source_evidence_ids") or ())
        if obs_summary and (obs_sources or not claims):
            obs_line = f"\n群内观察（{sanitize_card_text(str(group_observation.get('scope') or '本群'))[:40]}）：{obs_summary}"
            if total_len + len(obs_line) <= max_chars or not sections:
                sections.append(obs_line)
                total_len += len(obs_line)
                _add_roots_and_grant(obs_sources)

    # 3. Tentative impressions & inferred views (ONLY when direct interaction exists or legacy caller didn't disable)
    if has_direct_interaction is not False:
        view_lines: list[str] = []
        seen_views: set[str] = set()
        for imp in impressions or ():
            if len(view_lines) >= 3:
                break
            imp_sources = tuple(imp.get("source_evidence_ids") or ())
            summary = sanitize_card_text(imp.get("summary") or "")[:100]
            if not summary or not imp_sources or summary in seen_views:
                continue
            line = f"\n- {summary}"
            prefix = "\n盈盈看法（暂定）：" if not view_lines else ""
            if total_len + len(prefix) + len(line) > max_chars and (sections or view_lines):
                break
            if prefix:
                total_len += len(prefix)
            seen_views.add(summary)
            view_lines.append(line)
            total_len += len(line)
            _add_roots_and_grant(imp_sources)
        for aspect, value, claim in inferred_views:
            if len(view_lines) >= 3:
                break
            text_val = f"{aspect}：{value}"
            if text_val in seen_views:
                continue
            line = f"\n- {text_val}"
            prefix = "\n盈盈看法（暂定）：" if not view_lines else ""
            if total_len + len(prefix) + len(line) > max_chars and (sections or view_lines):
                break
            if prefix:
                total_len += len(prefix)
            seen_views.add(text_val)
            view_lines.append(line)
            total_len += len(line)
            _add_roots_and_grant(claim.get("root_evidence_refs"), claim.get("authorization"))
        if view_lines:
            sections.append("\n盈盈看法（暂定）：" + "".join(view_lines))

    if not sections:
        return "", [], []
    return header + "".join(sections) + footer, sorted(roots), grants


def build_other_speakers_hints(
    *,
    speakers: list[dict] | tuple[dict, ...],
    topic: str,
    count_tokens=lambda text: len(text.encode("utf-8")),
    max_speakers: int = 3,
    max_tokens: int = 256,
) -> tuple[str, list[str], list[dict]]:
    """Build up to 3 topic-prioritized single-line hints within strict 256-token budget."""
    eligible: list[dict] = []
    for sp in speakers or ():
        claims = [
            c
            for c in (sp.get("claims") or ())
            if sanitize_card_text(c.get("aspect") or "") and sanitize_card_text(c.get("value") or "")
        ]
        obs = sp.get("group_observation")
        has_obs = (
            isinstance(obs, dict)
            and bool(sanitize_card_text(obs.get("summary") or ""))
            and bool(obs.get("source_evidence_ids"))
        )
        if not claims and not has_obs:
            continue
        eligible.append({**sp, "claims": claims, "group_observation": obs if has_obs else None})

    if not eligible:
        return "", [], []

    terms = _topic_terms(topic)
    eligible.sort(key=lambda sp: _speaker_relevance(sp, terms), reverse=True)

    header = "<group_speakers_hints>\n同群近期成员："
    footer = "\n</group_speakers_hints>"
    if count_tokens(header + footer) >= max_tokens:
        return "", [], []

    selected_lines: list[str] = []
    roots: set[str] = set()
    grants: list[dict] = []

    for sp in eligible[:max_speakers]:
        name = sanitize_card_text(sp.get("speaker_label") or "群友")[:16]
        band = sanitize_card_text(sp.get("band_label") or "略有印象")[:12]
        obs = sp.get("group_observation")
        claims = sp.get("claims") or ()

        snippet = ""
        line_roots: list[str] = []
        line_grants: list[dict] = []
        if claims:
            top = claims[0]
            aspect = sanitize_card_text(top.get("aspect") or "")[:12]
            val = sanitize_card_text(top.get("value") or "")[:24]
            snippet = f"{aspect}:{val}"
            line_roots.extend(top.get("root_evidence_refs") or ())
            if top.get("authorization") is not None:
                line_grants.append(top["authorization"])
        if obs is not None and (not snippet or len(snippet) < 16):
            obs_text = sanitize_card_text(obs.get("summary") or "")[:28]
            snippet = f"{snippet}；{obs_text}" if snippet else obs_text
            line_roots.extend(obs.get("source_evidence_ids") or ())

        if not snippet or not line_roots:
            continue

        line = f"\n- {name}({band})：{snippet}"
        candidate = header + "".join([*selected_lines, line]) + footer
        if count_tokens(candidate) > max_tokens:
            # Try shortening snippet to fit within remaining token budget
            while len(snippet) > 6 and count_tokens(header + "".join([*selected_lines, f"\n- {name}({band})：{snippet}"]) + footer) > max_tokens:
                snippet = snippet[:-2]
            line = f"\n- {name}({band})：{snippet}"
            candidate = header + "".join([*selected_lines, line]) + footer
            if count_tokens(candidate) > max_tokens:
                continue
        selected_lines.append(line)
        roots.update(str(r) for r in line_roots if r)
        grants.extend(line_grants)

    if not selected_lines:
        return "", [], []
    return header + "".join(selected_lines) + footer, sorted(roots), grants
