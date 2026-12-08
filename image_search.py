"""Bounded local SQLite image metadata, dual-index retrieval, and resumable backfill."""

from __future__ import annotations

import json
import re
from io import BytesIO

from .contracts import EvidenceRef

MAX_META_SCAN_FRAMES = 512
DEFAULT_SEARCH_LIMIT = 4
MAX_SEARCH_LIMIT = 5
MAX_UNOBSERVED_CANDIDATES = 3
MAX_OBSERVATION_EXCERPT_CHARS = 500
MAX_CAPTION_EXCERPT_CHARS = 200
MAX_ADJACENT_MESSAGES = 2
MAX_ADJACENT_TEXT_CHARS = 160
ADJACENT_TIME_WINDOW_MS = 120_000
MAX_SEARCH_TOKENS_PER_TEXT = 512

_CJK_RUN_RE = re.compile(r"[\u3400-\u4dbf\u4e00-\u9fff]+")
_ASCII_WORD_RE = re.compile(r"[a-z0-9][a-z0-9_-]{1,63}")
_TERM_SPLIT_RE = re.compile(r"[\s,，。！？?!、:：;；/\\|()（）\[\]【】\"'“”‘’<>《》]+")

SEARCH_CHAT_IMAGES_TOOL = {
    "type": "function",
    "function": {
        "name": "search_chat_images",
        "description": (
            "在当前会话、当前账号的已保存历史图片中按关键词或主题找图。"
            "只检索本地 SQLite 已存的识图描述、图注与同消息/邻接线索；"
            "如果已有识图文字未命中，会给出少量仍有效的未识读图片候选，必要时再决定是否用 inspect_image 补读一张。"
        ),
        "parameters": {
            "type": "object",
            "properties": {
                "query": {
                    "type": "string",
                    "description": "要查找的图片主题、关键词或短语（支持中文短词与连续子串）",
                },
                "include_unobserved": {
                    "type": "boolean",
                    "description": "本地识图文字未命中时，是否返回少量未识读历史图片候选。默认 true。",
                },
                "limit": {
                    "type": "integer",
                    "minimum": 1,
                    "maximum": MAX_SEARCH_LIMIT,
                    "description": "最多返回多少条命中记录（1-5，默认 4）。",
                },
            },
            "required": ["query"],
            "additionalProperties": False,
        },
    },
}


def _has_table(conn, table_name: str) -> bool:
    return (
        conn.execute(
            "SELECT 1 FROM sqlite_master WHERE name=?",
            (table_name,),
        ).fetchone()
        is not None
    )


def _cutoff_seq(conn) -> int:
    row = conn.execute("SELECT cutoff_seq FROM yy_memory_reset WHERE id=1").fetchone()
    return int(row[0] or 0) if row is not None else 0


def search_chat_images_args(arguments: dict) -> tuple[str, bool, int] | None:
    """Validate arguments for the `search_chat_images` conversation tool."""
    if not isinstance(arguments, dict) or (
        set(arguments) - {"query", "include_unobserved", "limit"}
    ):
        return None
    query = arguments.get("query")
    include_unobserved = arguments.get("include_unobserved", True)
    limit = arguments.get("limit", DEFAULT_SEARCH_LIMIT)
    if (
        not isinstance(query, str)
        or not query.strip()
        or len(query.strip()) > 128
        or type(include_unobserved) is not bool
        or type(limit) is not int
        or not (1 <= limit <= MAX_SEARCH_LIMIT)
    ):
        return None
    return query.strip(), include_unobserved, limit


def extract_image_metadata(original: bytes | None) -> dict:
    """Extract cheap container metadata without invoking any external model or downloader."""
    meta = {
        "media_format": None,
        "width": None,
        "height": None,
        "frame_count": None,
        "duration_ms": None,
        "screenshot_hint": 0,
    }
    if not original:
        return meta
    try:
        from PIL import Image

        with Image.open(BytesIO(original)) as opened:
            fmt = str(opened.format or "").upper() or None
            width, height = opened.size
            meta["media_format"] = fmt
            meta["width"] = int(width) if width else None
            meta["height"] = int(height) if height else None
            is_animated = bool(getattr(opened, "is_animated", False)) or fmt == "GIF"
            if is_animated:
                frames = 0
                duration_ms = 0
                while frames < MAX_META_SCAN_FRAMES:
                    try:
                        opened.seek(frames)
                    except EOFError:
                        break
                    delay = opened.info.get("duration", 0)
                    if isinstance(delay, (int, float)) and delay > 0:
                        duration_ms += int(delay)
                    frames += 1
                meta["frame_count"] = max(1, frames)
                meta["duration_ms"] = duration_ms if frames > 1 else 0
            else:
                meta["frame_count"] = 1
                meta["duration_ms"] = 0
            if (
                fmt != "GIF"
                and (meta["frame_count"] or 1) == 1
                and meta["width"]
                and meta["height"]
                and (
                    (min(meta["width"], meta["height"]) >= 320 and max(meta["width"], meta["height"]) >= 640)
                    or (meta["width"] >= 720 and meta["height"] >= 400)
                )
            ):
                meta["screenshot_hint"] = 1
    except Exception:
        return meta
    return meta


def extract_search_tokens(text: str, *, max_tokens: int = MAX_SEARCH_TOKENS_PER_TEXT) -> list[str]:
    """Extract normalized CJK 2-char bigrams and ASCII terms for short-query retrieval."""
    if not text:
        return []
    lowered = text.lower()
    seen: set[str] = set()
    tokens: list[str] = []

    def add(token: str) -> bool:
        if token in seen:
            return True
        seen.add(token)
        tokens.append(token)
        return len(tokens) < max_tokens

    for run in _CJK_RUN_RE.findall(lowered):
        if len(run) == 1:
            continue
        for idx in range(len(run) - 1):
            if not add(run[idx : idx + 2]):
                return tokens
    for word in _ASCII_WORD_RE.findall(lowered):
        if not add(word):
            return tokens
    return tokens


def _parse_observations_text(observations_json: str | None) -> str:
    if not observations_json:
        return ""
    try:
        loaded = json.loads(observations_json)
    except (TypeError, ValueError):
        return ""
    if not isinstance(loaded, dict):
        return ""
    parts: list[str] = []
    for value in loaded.values():
        if not isinstance(value, dict) or value.get("status") != "observed":
            continue
        obs = value.get("observation")
        if isinstance(obs, str) and obs.strip():
            parts.append(obs.strip())
    return "\n".join(parts)


def _extract_origin_caption(origin_json: str | None) -> str:
    if not origin_json:
        return ""
    try:
        origin = json.loads(origin_json)
    except (TypeError, ValueError):
        return ""
    if not isinstance(origin, dict):
        return ""
    parts = [
        str(origin[key]).strip()
        for key in ("title", "caption", "alt")
        if isinstance(origin.get(key), str) and str(origin.get(key)).strip()
    ]
    return " ".join(parts)


def _read_active_payload_text(conn, *, evidence_id: str, scope: str) -> str:
    row = conn.execute(
        "SELECT text FROM yy_payloads WHERE owner_evidence_id=? AND scope=? AND status='active' "
        "ORDER BY revision DESC LIMIT 1",
        (evidence_id, scope),
    ).fetchone()
    if row is None or not isinstance(row["text"], str):
        return ""
    return row["text"].strip()


def _delete_image_ids_from_index(conn, image_ids: list[str]) -> None:
    if not image_ids:
        return
    unique_ids = list(dict.fromkeys(image_ids))
    placeholders = ",".join("?" for _ in unique_ids)
    for table, col in (
        ("yy_image_search_fts", "image_id"),
        ("yy_image_search_bigrams", "image_id"),
        ("yy_image_search_docs", "image_id"),
        ("yy_image_metadata", "image_id"),
    ):
        if _has_table(conn, table):
            conn.execute(f"DELETE FROM {table} WHERE {col} IN ({placeholders})", unique_ids)


def remove_image_index_for_evidence(conn, evidence_id: str) -> None:
    """Remove all search/metadata index rows belonging to an invalidated evidence record."""
    ids: list[str] = []
    if _has_table(conn, "yy_images"):
        ids.extend(
            row[0]
            for row in conn.execute(
                "SELECT id FROM yy_images WHERE evidence_id=?", (evidence_id,)
            ).fetchall()
        )
    if _has_table(conn, "yy_image_search_docs"):
        ids.extend(
            row[0]
            for row in conn.execute(
                "SELECT image_id FROM yy_image_search_docs WHERE evidence_id=?",
                (evidence_id,),
            ).fetchall()
        )
    if _has_table(conn, "yy_image_metadata"):
        ids.extend(
            row[0]
            for row in conn.execute(
                "SELECT image_id FROM yy_image_metadata WHERE evidence_id=?",
                (evidence_id,),
            ).fetchall()
        )
    _delete_image_ids_from_index(conn, ids)


def remove_image_index_through_seq(conn, cutoff_seq: int) -> None:
    """Purge indexed metadata and search rows at or below the memory reset watermark."""
    ids: list[str] = []
    for table in ("yy_image_metadata", "yy_image_search_docs"):
        if _has_table(conn, table):
            ids.extend(
                row[0]
                for row in conn.execute(
                    f"SELECT image_id FROM {table} WHERE ingest_seq<=? "
                    f"OR evidence_id IN (SELECT id FROM yy_evidence WHERE ingest_seq<=?)",
                    (cutoff_seq, cutoff_seq),
                ).fetchall()
            )
    if _has_table(conn, "yy_image_search_fts"):
        fts_orphans = [
            row[0]
            for row in conn.execute(
                "SELECT image_id FROM yy_image_search_fts WHERE image_id NOT IN (SELECT id FROM yy_images)"
            ).fetchall()
        ]
        ids.extend(fts_orphans)
    _delete_image_ids_from_index(conn, ids)
    if _has_table(conn, "yy_image_index_backfill"):
        conn.execute(
            "INSERT INTO yy_image_index_backfill VALUES(1,?, '', 0, 0, 0) "
            "ON CONFLICT(id) DO UPDATE SET "
            "last_ingest_seq=MAX(yy_image_index_backfill.last_ingest_seq, excluded.last_ingest_seq), "
            "last_image_id=CASE WHEN yy_image_index_backfill.last_ingest_seq<=excluded.last_ingest_seq THEN '' ELSE yy_image_index_backfill.last_image_id END",
            (cutoff_seq,),
        )


def sync_image_index_for_image(conn, image_id: str, *, now_ms: int = 0) -> bool:
    """Synchronize metadata, FTS5 trigram, and bigram indexes for one image row."""
    if not _has_table(conn, "yy_image_metadata"):
        return False
    row = conn.execute(
        "SELECT i.id, i.evidence_id, i.position, i.origin_json, i.original, i.observations_json, "
        "e.revision AS evidence_revision, e.scope, e.ingest_seq, e.occurred_at, e.external_id, e.status "
        "FROM yy_images i JOIN yy_evidence e ON e.id=i.evidence_id WHERE i.id=?",
        (image_id,),
    ).fetchone()
    cutoff = _cutoff_seq(conn)
    if row is None or row["status"] != "active" or int(row["ingest_seq"]) <= cutoff:
        _delete_image_ids_from_index(conn, [image_id])
        return False

    observation_text = _parse_observations_text(row["observations_json"])
    origin_caption = _extract_origin_caption(row["origin_json"])
    message_text = _read_active_payload_text(
        conn, evidence_id=row["evidence_id"], scope=row["scope"]
    )
    caption_text = " ".join(part for part in (origin_caption, message_text) if part).strip()
    has_observation = 1 if observation_text.strip() else 0

    existing_meta = conn.execute(
        "SELECT media_format, width, height, frame_count, duration_ms, screenshot_hint "
        "FROM yy_image_metadata WHERE image_id=?",
        (image_id,),
    ).fetchone()
    if (
        existing_meta is not None
        and (existing_meta["media_format"] is not None or existing_meta["width"] is not None)
    ):
        meta = {
            "media_format": existing_meta["media_format"],
            "width": existing_meta["width"],
            "height": existing_meta["height"],
            "frame_count": existing_meta["frame_count"],
            "duration_ms": existing_meta["duration_ms"],
            "screenshot_hint": existing_meta["screenshot_hint"],
        }
    else:
        meta = extract_image_metadata(row["original"])

    conn.execute(
        "INSERT INTO yy_image_metadata VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?) "
        "ON CONFLICT(image_id) DO UPDATE SET "
        "evidence_id=excluded.evidence_id, scope=excluded.scope, ingest_seq=excluded.ingest_seq, "
        "occurred_at=excluded.occurred_at, position=excluded.position, "
        "media_format=COALESCE(excluded.media_format, yy_image_metadata.media_format), "
        "width=COALESCE(excluded.width, yy_image_metadata.width), "
        "height=COALESCE(excluded.height, yy_image_metadata.height), "
        "frame_count=COALESCE(excluded.frame_count, yy_image_metadata.frame_count), "
        "duration_ms=COALESCE(excluded.duration_ms, yy_image_metadata.duration_ms), "
        "has_observation=excluded.has_observation, "
        "screenshot_hint=MAX(excluded.screenshot_hint, yy_image_metadata.screenshot_hint), "
        "updated_at=excluded.updated_at",
        (
            image_id,
            row["evidence_id"],
            row["scope"],
            int(row["ingest_seq"]),
            int(row["occurred_at"]),
            int(row["position"]),
            meta["media_format"],
            meta["width"],
            meta["height"],
            meta["frame_count"],
            meta["duration_ms"],
            has_observation,
            int(meta["screenshot_hint"]),
            now_ms,
        ),
    )

    if _has_table(conn, "yy_image_search_docs"):
        conn.execute(
            "INSERT INTO yy_image_search_docs VALUES(?,?,?,?,?,?,?,?,?,?) "
            "ON CONFLICT(image_id) DO UPDATE SET "
            "evidence_id=excluded.evidence_id, evidence_revision=excluded.evidence_revision, "
            "scope=excluded.scope, ingest_seq=excluded.ingest_seq, occurred_at=excluded.occurred_at, "
            "external_id=excluded.external_id, observation_text=excluded.observation_text, "
            "caption_text=excluded.caption_text, updated_at=excluded.updated_at",
            (
                image_id,
                row["evidence_id"],
                int(row["evidence_revision"]),
                row["scope"],
                int(row["ingest_seq"]),
                int(row["occurred_at"]),
                row["external_id"],
                observation_text,
                caption_text,
                now_ms,
            ),
        )

    if _has_table(conn, "yy_image_search_fts"):
        conn.execute("DELETE FROM yy_image_search_fts WHERE image_id=?", (image_id,))
        conn.execute(
            "INSERT INTO yy_image_search_fts(image_id, scope, observation_text, caption_text) "
            "VALUES(?,?,?,?)",
            (image_id, row["scope"], observation_text, caption_text),
        )

    if _has_table(conn, "yy_image_search_bigrams"):
        conn.execute("DELETE FROM yy_image_search_bigrams WHERE image_id=?", (image_id,))
        bigram_rows: list[tuple[str, str, str, str, int]] = []
        seq = int(row["ingest_seq"])
        for token in extract_search_tokens(observation_text):
            bigram_rows.append((row["scope"], token, image_id, "observation", seq))
        for token in extract_search_tokens(caption_text):
            bigram_rows.append((row["scope"], token, image_id, "caption", seq))
        if bigram_rows:
            conn.executemany(
                "INSERT OR IGNORE INTO yy_image_search_bigrams VALUES(?,?,?,?,?)",
                bigram_rows,
            )
    return True


def sync_image_index_for_evidence(conn, evidence_id: str, *, now_ms: int = 0) -> int:
    """Synchronize all image index entries linked to one evidence row."""
    if not _has_table(conn, "yy_image_metadata"):
        return 0
    rows = conn.execute(
        "SELECT id FROM yy_images WHERE evidence_id=? ORDER BY position ASC",
        (evidence_id,),
    ).fetchall()
    synced = 0
    for row in rows:
        if sync_image_index_for_image(conn, row["id"], now_ms=now_ms):
            synced += 1
    return synced


def backfill_image_index(
    conn,
    *,
    now_ms: int = 0,
    batch_size: int = 100,
    max_batches: int | None = None,
) -> dict:
    """Resumably backfill image metadata and text indexes from existing SQLite rows only."""
    if not _has_table(conn, "yy_image_metadata") or not _has_table(conn, "yy_image_index_backfill"):
        return {"processed": 0, "total_processed": 0, "completed": True, "last_ingest_seq": 0, "last_image_id": ""}
    if batch_size < 1:
        raise ValueError("INVALID_BATCH_SIZE")
    conn.execute(
        "INSERT OR IGNORE INTO yy_image_index_backfill VALUES(1, 0, '', 0, 0, ?)",
        (now_ms,),
    )
    state = conn.execute("SELECT * FROM yy_image_index_backfill WHERE id=1").fetchone()
    last_seq = int(state["last_ingest_seq"])
    last_id = str(state["last_image_id"] or "")
    total_processed = int(state["processed_count"])
    completed = bool(state["completed"])
    cutoff = _cutoff_seq(conn)
    last_seq = max(last_seq, cutoff)
    batch_processed = 0
    batches_run = 0

    while True:
        if max_batches is not None and batches_run >= max_batches:
            break
        rows = conn.execute(
            "SELECT i.id, e.ingest_seq "
            "FROM yy_images i JOIN yy_evidence e ON e.id=i.evidence_id "
            "WHERE e.status='active' AND e.ingest_seq>? "
            "AND (e.ingest_seq>? OR (e.ingest_seq=? AND i.id>?)) "
            "ORDER BY e.ingest_seq ASC, i.id ASC LIMIT ?",
            (cutoff, last_seq, last_seq, last_id, batch_size),
        ).fetchall()
        if not rows:
            completed = True
            break
        batches_run += 1
        for row in rows:
            sync_image_index_for_image(conn, row["id"], now_ms=now_ms)
            last_seq = int(row["ingest_seq"])
            last_id = row["id"]
            batch_processed += 1
            total_processed += 1
        completed = len(rows) < batch_size
        if completed:
            break

    conn.execute(
        "UPDATE yy_image_index_backfill "
        "SET last_ingest_seq=?, last_image_id=?, processed_count=?, completed=?, updated_at=? "
        "WHERE id=1",
        (last_seq, last_id, total_processed, int(completed), now_ms),
    )
    return {
        "processed": batch_processed,
        "total_processed": total_processed,
        "completed": completed,
        "last_ingest_seq": last_seq,
        "last_image_id": last_id,
    }


def ensure_scope_backfilled(conn, *, scope: str, now_ms: int = 0, max_rows: int = 200) -> int:
    """Incrementally index any unindexed active post-reset images in `scope`."""
    if not _has_table(conn, "yy_image_metadata"):
        return 0
    cutoff = _cutoff_seq(conn)
    missing = conn.execute(
        "SELECT i.id FROM yy_images i "
        "JOIN yy_evidence e ON e.id=i.evidence_id "
        "LEFT JOIN yy_image_metadata m ON m.image_id=i.id "
        "LEFT JOIN yy_image_search_docs d ON d.image_id=i.id "
        "WHERE e.scope=? AND e.status='active' AND e.ingest_seq>? "
        "AND (m.image_id IS NULL OR d.image_id IS NULL OR d.evidence_revision!=e.revision) "
        "ORDER BY e.ingest_seq DESC, i.id ASC LIMIT ?",
        (scope, cutoff, max_rows),
    ).fetchall()
    count = 0
    for row in missing:
        if sync_image_index_for_image(conn, row["id"], now_ms=now_ms):
            count += 1
    return count


def has_historical_images(
    conn,
    *,
    scope: str,
    max_ingest_seq: int,
    exclude_image_ids: set[str] | tuple[str, ...] = (),
) -> bool:
    """Return True when the scope has active post-reset images outside current exclusion set."""
    cutoff = _cutoff_seq(conn)
    if not exclude_image_ids:
        row = conn.execute(
            "SELECT 1 FROM yy_images i JOIN yy_evidence e ON e.id=i.evidence_id "
            "WHERE e.scope=? AND e.status='active' AND e.ingest_seq>? AND e.ingest_seq<=? LIMIT 1",
            (scope, cutoff, max_ingest_seq),
        ).fetchone()
        return row is not None
    excluded = tuple(dict.fromkeys(exclude_image_ids))
    placeholders = ",".join("?" for _ in excluded)
    row = conn.execute(
        f"SELECT 1 FROM yy_images i JOIN yy_evidence e ON e.id=i.evidence_id "
        f"WHERE e.scope=? AND e.status='active' AND e.ingest_seq>? AND e.ingest_seq<=? "
        f"AND i.id NOT IN ({placeholders}) LIMIT 1",
        (scope, cutoff, max_ingest_seq, *excluded),
    ).fetchone()
    return row is not None


def _query_terms(query: str) -> list[str]:
    terms: list[str] = []
    seen: set[str] = set()
    normalized = query.strip()
    if normalized:
        seen.add(normalized.lower())
        terms.append(normalized)
    for part in _TERM_SPLIT_RE.split(normalized):
        clean = part.strip()
        if clean and clean.lower() not in seen:
            seen.add(clean.lower())
            terms.append(clean)
    return terms[:12]


def _fts_phrase(term: str) -> str:
    return '"' + term.replace('"', '""') + '"'


def _best_excerpt(text: str, terms: list[str], *, limit: int) -> str:
    clean = " ".join(text.split())
    if len(clean) <= limit:
        return clean
    lowered = clean.lower()
    hit_pos = -1
    for term in terms:
        pos = lowered.find(term.lower())
        if pos != -1 and (hit_pos == -1 or pos < hit_pos):
            hit_pos = pos
    if hit_pos <= limit // 3:
        return clean[: limit - 1] + "…"
    start = max(0, hit_pos - limit // 3)
    end = min(len(clean), start + limit - 1)
    prefix = "…" if start > 0 else ""
    suffix = "…" if end < len(clean) else ""
    return prefix + clean[start:end] + suffix


def _adjacent_messages(
    conn,
    payloads,
    *,
    scope: str,
    target_evidence_id: str,
    target_ingest_seq: int,
    target_occurred_at: int,
    max_ingest_seq: int,
    cutoff: int,
) -> tuple[list[dict], list[EvidenceRef]]:
    rows = conn.execute(
        "SELECT id, revision, external_id, ingest_seq, occurred_at, payload_ref "
        "FROM yy_evidence "
        "WHERE scope=? AND kind='message' AND status='active' "
        "AND ingest_seq>? AND ingest_seq<=? AND id!=? "
        "AND ingest_seq BETWEEN ? AND ? "
        "AND occurred_at BETWEEN ? AND ? "
        "ORDER BY ABS(ingest_seq - ?) ASC, ingest_seq ASC LIMIT ?",
        (
            scope,
            cutoff,
            max_ingest_seq,
            target_evidence_id,
            target_ingest_seq - 2,
            target_ingest_seq + 2,
            target_occurred_at - ADJACENT_TIME_WINDOW_MS,
            target_occurred_at + ADJACENT_TIME_WINDOW_MS,
            target_ingest_seq,
            MAX_ADJACENT_MESSAGES,
        ),
    ).fetchall()
    clues: list[dict] = []
    refs: list[EvidenceRef] = []
    for row in rows:
        try:
            text = payloads.read(row["payload_ref"], scope=scope)
        except Exception:
            text = ""
        text = " ".join(text.split())
        if not text:
            continue
        clues.append(
            {
                "evidence_id": row["id"],
                "evidence_revision": int(row["revision"]),
                "message_id": row["external_id"],
                "distance_from_image": int(row["ingest_seq"]) - target_ingest_seq,
                "text": text[:MAX_ADJACENT_TEXT_CHARS],
                "clue_only": True,
            }
        )
        refs.append(EvidenceRef(id=row["id"], revision=int(row["revision"])))
    return clues, refs


def _row_metadata_summary(row) -> dict:
    return {
        "format": row["media_format"],
        "width": row["width"],
        "height": row["height"],
        "frame_count": row["frame_count"],
        "duration_ms": row["duration_ms"],
        "screenshot_hint": bool(row["screenshot_hint"]),
    }


def _score_candidate(
    *,
    query_lower: str,
    terms: list[str],
    query_bigrams: set[str],
    observation_text: str,
    caption_text: str,
    reply_hit: bool,
    source_seq: int,
    image_seq: int,
) -> tuple[float, list[str]]:
    obs_lower = observation_text.lower()
    cap_lower = caption_text.lower()
    score = 0.0
    matched_fields: list[str] = []

    if query_lower and query_lower in obs_lower:
        score += 12.0
        matched_fields.append("observation")
    if query_lower and query_lower in cap_lower:
        score += 4.0
        matched_fields.append("caption")

    for term in terms:
        t_low = term.lower()
        if len(t_low) < 2:
            continue
        if t_low in obs_lower:
            score += 5.0
            if "observation" not in matched_fields:
                matched_fields.append("observation")
        if t_low in cap_lower:
            score += 2.0
            if "caption" not in matched_fields:
                matched_fields.append("caption")

    if query_bigrams and not matched_fields:
        obs_tokens = set(extract_search_tokens(obs_lower))
        cap_tokens = set(extract_search_tokens(cap_lower))
        obs_overlap = len(query_bigrams & obs_tokens)
        cap_overlap = len(query_bigrams & cap_tokens)
        if obs_overlap:
            score += obs_overlap * 2.5
            matched_fields.append("observation")
        if cap_overlap:
            score += cap_overlap * 1.0
            matched_fields.append("caption")

    if not matched_fields:
        return 0.0, matched_fields
    if reply_hit:
        score += 8.0
    distance = max(0, source_seq - image_seq)
    score += 1.0 / (1.0 + distance / 40.0)
    return score, matched_fields


def search_chat_images(
    conn,
    payloads,
    *,
    scope: str,
    source: dict,
    query: str,
    include_unobserved: bool = True,
    limit: int = DEFAULT_SEARCH_LIMIT,
    exclude_image_ids: set[str] | frozenset[str] = frozenset(),
    now_ms: int = 0,
) -> tuple[dict, list[dict], list[EvidenceRef]]:
    """Search scoped historical images via FTS5 trigram + bigram index + unobserved fallback."""
    ensure_scope_backfilled(conn, scope=scope, now_ms=now_ms)
    cutoff = _cutoff_seq(conn)
    max_seq = int(source["ingest_seq"])
    reply_row = conn.execute(
        "SELECT reply_to FROM yy_message_observations WHERE evidence_id=?",
        (source["id"],),
    ).fetchone()
    reply_external_id = reply_row["reply_to"] if reply_row else None

    terms = _query_terms(query)
    query_lower = query.strip().lower()
    query_bigrams = set(extract_search_tokens(query_lower))
    candidate_ids: set[str] = set()

    # 1) FTS5 trigram lookup for terms >= 3 chars (strictly post-filter by scope via JOIN).
    fts_terms = [t for t in terms if len(t) >= 3]
    if fts_terms and _has_table(conn, "yy_image_search_fts"):
        fts_expr = " OR ".join(_fts_phrase(t) for t in fts_terms)
        try:
            fts_rows = conn.execute(
                "SELECT d.image_id "
                "FROM yy_image_search_fts f "
                "JOIN yy_image_search_docs d ON d.image_id=f.image_id "
                "JOIN yy_evidence e ON e.id=d.evidence_id "
                "WHERE yy_image_search_fts MATCH ? "
                "AND d.scope=? AND e.scope=? AND e.status='active' "
                "AND e.revision=d.evidence_revision AND e.ingest_seq>? AND e.ingest_seq<=? "
                "LIMIT 40",
                (fts_expr, scope, scope, cutoff, max_seq),
            ).fetchall()
            candidate_ids.update(row["image_id"] for row in fts_rows)
        except Exception:
            pass

    # 2) Scoped bigram/short-word index lookup (handles 2-char Chinese words like '基督').
    if query_bigrams and _has_table(conn, "yy_image_search_bigrams"):
        token_list = tuple(sorted(query_bigrams)[:24])
        placeholders = ",".join("?" for _ in token_list)
        bg_rows = conn.execute(
            f"SELECT b.image_id FROM yy_image_search_bigrams b "
            f"JOIN yy_image_search_docs d ON d.image_id=b.image_id "
            f"JOIN yy_evidence e ON e.id=d.evidence_id "
            f"WHERE b.scope=? AND b.token IN ({placeholders}) "
            f"AND b.ingest_seq>? AND b.ingest_seq<=? "
            f"AND d.scope=? AND e.scope=? AND e.status='active' AND e.revision=d.evidence_revision "
            f"ORDER BY b.ingest_seq DESC LIMIT 60",
            (scope, *token_list, cutoff, max_seq, scope, scope),
        ).fetchall()
        candidate_ids.update(row["image_id"] for row in bg_rows)

    # 3) Always consider images directly belonging to a quoted reply target.
    if reply_external_id:
        reply_imgs = conn.execute(
            "SELECT i.id FROM yy_images i JOIN yy_evidence e ON e.id=i.evidence_id "
            "WHERE e.scope=? AND e.status='active' AND e.external_id=? "
            "AND e.ingest_seq>? AND e.ingest_seq<=? LIMIT 10",
            (scope, reply_external_id, cutoff, max_seq),
        ).fetchall()
        candidate_ids.update(row["id"] for row in reply_imgs)

    candidate_ids.difference_update(exclude_image_ids)

    scored: list[tuple[float, dict, list[str], dict]] = []
    if candidate_ids:
        cand_list = tuple(sorted(candidate_ids)[:80])
        placeholders = ",".join("?" for _ in cand_list)
        rows = conn.execute(
            f"SELECT i.id, i.position, i.origin_json, i.original IS NOT NULL AS available, i.observations_json, "
            f"e.id AS evidence_id, e.revision, e.external_id, e.actor_json, e.ingest_seq, e.occurred_at, "
            f"d.observation_text, d.caption_text, "
            f"m.media_format, m.width, m.height, m.frame_count, m.duration_ms, m.screenshot_hint "
            f"FROM yy_images i "
            f"JOIN yy_evidence e ON e.id=i.evidence_id "
            f"JOIN yy_image_search_docs d ON d.image_id=i.id "
            f"JOIN yy_image_metadata m ON m.image_id=i.id "
            f"WHERE i.id IN ({placeholders}) AND e.scope=? AND e.status='active' "
            f"AND e.revision=d.evidence_revision AND e.ingest_seq>? AND e.ingest_seq<=?",
            (*cand_list, scope, cutoff, max_seq),
        ).fetchall()
        for row in rows:
            reply_hit = bool(reply_external_id and row["external_id"] == reply_external_id)
            score, matched_fields = _score_candidate(
                query_lower=query_lower,
                terms=terms,
                query_bigrams=query_bigrams,
                observation_text=row["observation_text"] or "",
                caption_text=row["caption_text"] or "",
                reply_hit=reply_hit,
                source_seq=max_seq,
                image_seq=int(row["ingest_seq"]),
            )
            if score <= 0:
                continue
            scored.append((score, dict(row), matched_fields, {"reply_hit": reply_hit}))

    scored.sort(key=lambda item: (item[0], int(item[1]["ingest_seq"])), reverse=True)
    selected = scored[:limit]

    if selected:
        matches: list[dict] = []
        matched_rows: list[dict] = []
        refs: dict[str, EvidenceRef] = {}
        for _, row, matched_fields, flags in selected:
            refs.setdefault(
                row["evidence_id"],
                EvidenceRef(id=row["evidence_id"], revision=int(row["revision"])),
            )
            adj_clues, adj_refs = _adjacent_messages(
                conn,
                payloads,
                scope=scope,
                target_evidence_id=row["evidence_id"],
                target_ingest_seq=int(row["ingest_seq"]),
                target_occurred_at=int(row["occurred_at"]),
                max_ingest_seq=max_seq,
                cutoff=cutoff,
            )
            for ref in adj_refs:
                refs.setdefault(ref.id, ref)
            obs_text = row["observation_text"] or ""
            cap_text = row["caption_text"] or ""
            is_observed = bool(obs_text.strip())
            matches.append(
                {
                    "image_id": row["id"],
                    "evidence_id": row["evidence_id"],
                    "evidence_revision": int(row["revision"]),
                    "message_id": row["external_id"],
                    "occurred_at": int(row["occurred_at"]),
                    "distance_messages": max(0, max_seq - int(row["ingest_seq"])),
                    "position": int(row["position"]) + 1,
                    "source_type": "observed_image" if is_observed else "image_caption_clue",
                    "observed": is_observed,
                    "matched_in": matched_fields,
                    "reply_match": flags["reply_hit"],
                    "available": bool(row["available"]),
                    "image_metadata": _row_metadata_summary(row),
                    "image_observation_excerpt": (
                        _best_excerpt(obs_text, terms, limit=MAX_OBSERVATION_EXCERPT_CHARS)
                        if is_observed
                        else None
                    ),
                    "caption_excerpt": (
                        _best_excerpt(cap_text, terms, limit=MAX_CAPTION_EXCERPT_CHARS)
                        if cap_text
                        else None
                    ),
                    "adjacent_messages": adj_clues,
                }
            )
            matched_rows.append(row)
        payload = {
            "status": "local_hit",
            "query": query,
            "match_count": len(matches),
            "matches": matches,
            "provenance_note": "image_observation_excerpt 来自已保存识图描述；caption_excerpt 与 adjacent_messages 仅为发送时的上下文线索。",
        }
        return payload, matched_rows, list(refs.values())

    # 4) Unobserved image fallback: zero vision/model cost, bounded index scan.
    if include_unobserved:
        unobserved_rows = conn.execute(
            "SELECT i.id, i.position, i.origin_json, i.original IS NOT NULL AS available, i.observations_json, "
            "e.id AS evidence_id, e.revision, e.external_id, e.actor_json, e.ingest_seq, e.occurred_at, "
            "d.caption_text, "
            "m.media_format, m.width, m.height, m.frame_count, m.duration_ms, m.screenshot_hint "
            "FROM yy_image_metadata m "
            "JOIN yy_images i ON i.id=m.image_id "
            "JOIN yy_evidence e ON e.id=i.evidence_id "
            "JOIN yy_image_search_docs d ON d.image_id=i.id "
            "WHERE m.scope=? AND m.has_observation=0 AND i.original IS NOT NULL "
            "AND e.scope=? AND e.status='active' AND e.revision=d.evidence_revision "
            "AND e.ingest_seq>? AND e.ingest_seq<=? "
            "ORDER BY m.ingest_seq DESC, m.position ASC LIMIT 40",
            (scope, scope, cutoff, max_seq),
        ).fetchall()
        fallback_ranked: list[tuple[float, dict, list[dict], list[EvidenceRef]]] = []
        for urow in unobserved_rows:
            if urow["id"] in exclude_image_ids:
                continue
            adj_clues, adj_refs = _adjacent_messages(
                conn,
                payloads,
                scope=scope,
                target_evidence_id=urow["evidence_id"],
                target_ingest_seq=int(urow["ingest_seq"]),
                target_occurred_at=int(urow["occurred_at"]),
                max_ingest_seq=max_seq,
                cutoff=cutoff,
            )
            combined_clue = " ".join(
                [urow["caption_text"] or "", *(c["text"] for c in adj_clues)]
            ).lower()
            clue_score = 0.0
            for term in terms:
                if len(term) >= 2 and term.lower() in combined_clue:
                    clue_score += 3.0
            if not clue_score and query_bigrams:
                clue_score += len(query_bigrams & set(extract_search_tokens(combined_clue))) * 1.5
            if urow["screenshot_hint"]:
                clue_score += 2.0
            if reply_external_id and urow["external_id"] == reply_external_id:
                clue_score += 5.0
            distance = max(0, max_seq - int(urow["ingest_seq"]))
            clue_score += 1.0 / (1.0 + distance / 30.0)
            fallback_ranked.append((clue_score, dict(urow), adj_clues, adj_refs))
        fallback_ranked.sort(
            key=lambda item: (item[0], int(item[1]["ingest_seq"])), reverse=True
        )
        chosen = fallback_ranked[: min(limit, MAX_UNOBSERVED_CANDIDATES)]
        if chosen:
            candidates: list[dict] = []
            cand_rows: list[dict] = []
            refs: dict[str, EvidenceRef] = {}
            for _, row, adj_clues, adj_refs in chosen:
                refs.setdefault(
                    row["evidence_id"],
                    EvidenceRef(id=row["evidence_id"], revision=int(row["revision"])),
                )
                for ref in adj_refs:
                    refs.setdefault(ref.id, ref)
                candidates.append(
                    {
                        "image_id": row["id"],
                        "evidence_id": row["evidence_id"],
                        "evidence_revision": int(row["revision"]),
                        "message_id": row["external_id"],
                        "occurred_at": int(row["occurred_at"]),
                        "distance_messages": max(0, max_seq - int(row["ingest_seq"])),
                        "position": int(row["position"]) + 1,
                        "source_type": "unobserved_image_candidate",
                        "observed": False,
                        "available": bool(row["available"]),
                        "image_metadata": _row_metadata_summary(row),
                        "caption_excerpt": (
                            _best_excerpt(row["caption_text"] or "", terms, limit=MAX_CAPTION_EXCERPT_CHARS)
                            if row["caption_text"]
                            else None
                        ),
                        "adjacent_messages": adj_clues,
                    }
                )
                cand_rows.append(row)
            return (
                {
                    "status": "unobserved_candidates_only",
                    "query": query,
                    "candidate_count": len(candidates),
                    "candidates": candidates,
                    "note": (
                        "以上历史图片尚未识读（当前仅提供元信息与相邻文案线索）。"
                        "若确实需要查看画面内容，可调用 inspect_image(image_id=..., question=...) 补读其中最多 1 张。"
                    ),
                },
                cand_rows,
                list(refs.values()),
            )

    return (
        {
            "status": "no_match",
            "query": query,
            "matches": [],
            "candidates": [],
        },
        [],
        [],
    )
