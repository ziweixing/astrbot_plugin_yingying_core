"""Event-bound QQ reply: one plugin call, host internals retain their semantics."""

import asyncio
import base64
import inspect
from pathlib import Path

from .host_tts import MAX_VOICE_BYTES, VoiceSynthesisError, cleanup_temp_audio
from .plugin_runner import DurableEventRegistry
from ..store import StoreError
from ..contracts import ScopeKey
from ..delivery import Receipt
from ..qq_expression import (
    CURATED_EMOJIS,
    SUPPORTED_VOICE_FORMATS,
    apply_addressee_fallback,
    resolve_adapter_capabilities,
)


class QQEventRegistry(DurableEventRegistry):
    def __init__(self, clock, capacity):
        super().__init__()
        self.clock, self.capacity = clock, capacity

    def add(self, scope, source_id, event):
        for key, (_, until) in list(self.events.items()):
            if until <= self.clock():
                self.events.pop(key, None)
        key = (scope, source_id)
        if key in self.events:
            return False
        if len(self.events) >= self.capacity:
            raise StoreError("MVP0_EVENT_CAPACITY")
        self.events[key] = (event, self.clock() + 300000)
        return True

    def get(self, scope, source_id):
        item = self.events.get((scope, source_id))
        if item is None:
            return None
        if item[1] <= self.clock():
            self.events.pop((scope, source_id), None)
            return None
        return item[0]

    def has_job(self, job, repository):
        row = repository.connection.execute(
            "SELECT external_id FROM yy_evidence WHERE id=? AND scope=? AND status='active'",
            (job["payload_ref"], job["scope"]),
        ).fetchone()
        return row is not None and self.get(job["scope"], row[0]) is not None

    def release_terminal(self, job, repository):
        row = repository.connection.execute(
            "SELECT j.state,e.external_id,e.id AS evidence_id,EXISTS(SELECT 1 FROM yy_speeches s WHERE s.scope=j.scope AND s.cause_id=j.dedup_key) AS has_speech FROM yy_jobs j JOIN yy_evidence e ON e.id=j.payload_ref WHERE j.id=?",
            (job["id"],),
        ).fetchone()
        if row and (
            row["state"] in ("failed", "cancelled", "expired")
            or (row["state"] == "completed" and not row["has_speech"])
        ):
            if repository.connection.execute(
                "SELECT 1 FROM sqlite_master WHERE name='yy_group_waits'"
            ).fetchone():
                if repository.connection.execute(
                    "SELECT 1 FROM yy_group_waits WHERE anchor_evidence_id=? AND state IN ('waiting','reevaluating') LIMIT 1",
                    (row["evidence_id"],),
                ).fetchone():
                    return
            self.events.pop((job["scope"], row["external_id"]), None)


class QQEventTransport:
    """Bound native event.send; normal return is a logical submission only."""

    def __init__(
        self,
        binding,
        registry,
        *,
        chain_factory=None,
        session_factory=None,
        notice_chain_factory=None,
        expression_chain_factory=None,
    ):
        self.binding, self.registry = binding, registry
        self.repository = None
        self.chain_factory = chain_factory or self._chain
        self.session_factory = session_factory or self._session
        self.notice_chain_factory = notice_chain_factory or self._notice_chain
        self.expression_chain_factory = expression_chain_factory
        self.multi_segment_enabled = False
        self.voice_synthesizer = None
        self.file_uploader = None
        self.emoji_catalog = None

    @staticmethod
    def _session(scope):
        from astrbot.core.platform.message_session import MessageSession
        from astrbot.core.platform.message_type import MessageType

        kind = (
            MessageType.GROUP_MESSAGE
            if scope.conversation_type == "group"
            else MessageType.FRIEND_MESSAGE
        )
        return MessageSession(scope.platform_instance, kind, scope.conversation_id)

    @staticmethod
    def _chain(text):
        from astrbot.core.message.message_event_result import MessageChain

        chain = MessageChain().message(text)
        chain.use_t2i_ = False
        chain.use_markdown_ = False
        return chain

    @staticmethod
    def _native_expression_chain(
        text,
        *,
        quote_id=None,
        emoji=None,
        voice=None,
        file_attachment=None,
    ):
        from astrbot.core.message.components import File, Image, Plain, Record, Reply
        from astrbot.core.message.message_event_result import MessageChain

        items = []
        if quote_id:
            items.append(Reply(id=quote_id))
        if voice is not None:
            voice_path = voice.get("path")
            voice_data = voice.get("data")
            if isinstance(voice_path, str) and voice_path.strip():
                items.append(Record.fromFileSystem(voice_path, text=text))
            elif isinstance(voice_data, (bytes, bytearray)) and len(voice_data) > 0:
                encoded = base64.b64encode(bytes(voice_data)).decode("ascii")
                items.append(Record.fromBase64(encoded, text=text))
            else:
                raise ValueError("VOICE_DATA_REQUIRED")
            if voice.get("mode") == "voice_with_text" and text:
                items.append(Plain(text=text))
        elif text:
            items.append(Plain(text=text))
        if emoji is not None:
            items.append(Image(file=emoji.get("asset_name", "")))
        if file_attachment is not None:
            items.append(
                File(
                    name=file_attachment.get("file_name", "work.txt"),
                    file=file_attachment.get("uploaded_ref") or "",
                )
            )
        chain = MessageChain()
        chain.chain = items
        chain.use_t2i_ = False
        chain.use_markdown_ = False
        return chain

    def _has_expression_table(self):
        return (
            self.repository is not None
            and self.repository.connection.execute(
                "SELECT 1 FROM sqlite_master WHERE type='table' AND name='yy_speech_expression'"
            ).fetchone()
            is not None
        )

    def _load_expression(self, speech_id):
        if not self._has_expression_table():
            return None
        row = self.repository.connection.execute(
            "SELECT * FROM yy_speech_expression WHERE speech_id=?",
            (speech_id,),
        ).fetchone()
        return dict(row) if row is not None else None

    def _has_next_prepared_segment(self, claim):
        if not self.multi_segment_enabled or self.repository is None:
            return False
        return bool(
            self.repository.connection.execute(
                "SELECT 1 FROM yy_speeches s JOIN yy_outbox o ON o.kind='speech' AND o.payload_ref=s.id "
                "WHERE s.id=? AND s.state IN ('queued','submitted') AND o.state='prepared' AND o.segment_no>?",
                (claim["speech_id"], claim["segment_no"]),
            ).fetchone()
        )

    def _update_expression(self, speech_id, **fields):
        if not self._has_expression_table() or not fields:
            return
        cols = ", ".join(f"{k}=?" for k in fields)
        vals = [*fields.values(), self.registry.clock(), speech_id]
        with self.repository.transaction() as conn:
            conn.execute(
                f"UPDATE yy_speech_expression SET {cols}, updated_at=? WHERE speech_id=?",
                vals,
            )

    def _resolve_trusted_umo(self, scope: str, *, event=None) -> str | None:
        from .host_channels import matches_session

        try:
            key = ScopeKey.parse(scope)
        except ValueError:
            return None
        origin = getattr(event, "unified_msg_origin", None) if event is not None else None
        if matches_session(
            origin, key.platform_instance, key.conversation_type == "group"
        ):
            return origin
        if self.repository is None:
            return None
        row = self.repository.connection.execute(
            "SELECT c.session_origin FROM yy_channel_sessions c "
            "JOIN yy_evidence e ON e.id=c.evidence_id AND e.scope=c.scope AND e.status='active' "
            "AND e.kind='message' AND e.source_type='adapter' AND e.visibility IN ('scope','public') "
            "JOIN yy_m3x_routes r ON r.evidence_id=e.id AND r.scope=c.scope AND r.account_id=c.account_id "
            "WHERE c.scope=?",
            (scope,),
        ).fetchone()
        if row is not None and matches_session(
            row[0], key.platform_instance, key.conversation_type == "group"
        ):
            return row[0]
        return None

    def _synth_accepts_umo(self) -> bool:
        try:
            sig = inspect.signature(self.voice_synthesizer)
        except (TypeError, ValueError):
            return False
        if "umo" in sig.parameters:
            return True
        return any(
            param.kind == inspect.Parameter.VAR_KEYWORD
            for param in sig.parameters.values()
        )

    async def _prepare_outbound_payload(self, claim, *, event=None):
        text = claim["text"]
        expr = self._load_expression(claim["speech_id"])
        if expr is None:
            return self.chain_factory(text), None

        caps = resolve_adapter_capabilities(self.binding, claim["scope"])
        quote_id = None
        emoji = None
        voice = None
        file_attachment = None
        has_media = False
        cleanup_paths: list[str] = []

        if (
            claim["segment_no"] == 0
            and expr["quote_state"] == "planned"
            and expr["quote_target_id"]
        ):
            anchor_ok = True
            if expr["quote_evidence_id"]:
                anchor_ok = bool(
                    self.repository.connection.execute(
                        "SELECT 1 FROM yy_evidence WHERE id=? AND scope=? AND status='active'",
                        (expr["quote_evidence_id"], claim["scope"]),
                    ).fetchone()
                )
            checker = getattr(self.registry, "is_quote_valid", None)
            if anchor_ok and callable(checker):
                anchor_ok = bool(checker(claim["scope"], expr["quote_target_id"]))
            if not anchor_ok:
                self._update_expression(
                    claim["speech_id"], quote_state="fallback_anchor_invalid"
                )
                text = apply_addressee_fallback(text, expr["quote_addressee"])
            elif not caps.get("native_quote"):
                self._update_expression(
                    claim["speech_id"], quote_state="fallback_no_capability"
                )
                text = apply_addressee_fallback(text, expr["quote_addressee"])
            else:
                quote_id = expr["quote_target_id"]

        if (
            expr["delivery_mode"] == "file_attachment"
            and expr["media_kind"] == "file"
            and claim["segment_no"] == 0
        ):
            uploaded_ref = None
            if self.file_uploader is not None:
                uploaded_ref = self.file_uploader(
                    scope=claim["scope"],
                    file_name=expr["file_name"],
                    text=expr["attachment_text"],
                )
                if inspect.isawaitable(uploaded_ref):
                    uploaded_ref = await uploaded_ref
            file_attachment = {
                "file_name": expr["file_name"] or "work.txt",
                "text": expr["attachment_text"] or "",
                "chars": len(expr["attachment_text"] or ""),
                "uploaded_ref": uploaded_ref,
            }
            has_media = True

        if (
            expr["media_kind"] == "emoji"
            and expr["media_state"] == "planned"
            and claim["segment_no"] == expr["segment_count"] - 1
        ):
            if not caps.get("emoji_image"):
                self._update_expression(
                    claim["speech_id"],
                    media_state="fallback_text",
                    media_fallback_reason="ADAPTER_EMOJI_UNAVAILABLE",
                )
            else:
                catalog = (
                    CURATED_EMOJIS
                    if self.emoji_catalog is None
                    else self.emoji_catalog
                )
                item = catalog.get(expr["media_ref"] or "")
                if item is None or not item.get("asset_name"):
                    self._update_expression(
                        claim["speech_id"],
                        media_state="fallback_text",
                        media_fallback_reason="EMOJI_ASSET_UNAVAILABLE",
                    )
                else:
                    emoji = dict(item)
                    has_media = True

        if (
            expr["media_kind"] == "voice"
            and expr["media_state"] == "planned"
            and claim["segment_no"] == 0
        ):
            if not caps.get("voice_record"):
                self._update_expression(
                    claim["speech_id"],
                    media_state="fallback_text",
                    media_fallback_reason="VOICE_CAPABILITY_UNAVAILABLE",
                )
            elif self.voice_synthesizer is None:
                self._update_expression(
                    claim["speech_id"],
                    media_state="fallback_text",
                    media_fallback_reason="VOICE_SYNTHESIZER_UNAVAILABLE",
                )
            else:
                local_cleanup = None
                try:
                    if self._synth_accepts_umo():
                        trusted_umo = self._resolve_trusted_umo(
                            claim["scope"], event=event
                        )
                        synthesized = self.voice_synthesizer(
                            text, umo=trusted_umo, scope=claim["scope"]
                        )
                    else:
                        synthesized = self.voice_synthesizer(text)
                    if inspect.isawaitable(synthesized):
                        synthesized = await synthesized
                    if not isinstance(synthesized, dict):
                        raise ValueError("VOICE_INVALID_FORMAT")
                    local_cleanup = synthesized.get("cleanup_path")
                    raw_data = synthesized.get("data")
                    raw_path = synthesized.get("path")
                    has_bytes = isinstance(raw_data, (bytes, bytearray)) and len(raw_data) > 0
                    has_path = isinstance(raw_path, str) and bool(raw_path.strip())
                    if not (has_bytes or has_path):
                        raise ValueError("VOICE_INVALID_FORMAT")
                    if has_bytes and len(raw_data) > MAX_VOICE_BYTES:
                        raise ValueError("VOICE_TOO_LARGE")
                    if synthesized.get("format") not in SUPPORTED_VOICE_FORMATS:
                        raise ValueError("VOICE_INVALID_FORMAT")
                    voice = {
                        **({"path": raw_path} if has_path else {}),
                        **({"data": bytes(raw_data)} if has_bytes else {}),
                        "format": synthesized["format"],
                        "text": text,
                        "mode": expr["delivery_mode"],
                    }
                    if isinstance(local_cleanup, str) and local_cleanup.strip():
                        cleanup_paths.append(local_cleanup)
                    has_media = True
                except Exception as exc:
                    if isinstance(local_cleanup, str) and local_cleanup.strip():
                        cleanup_temp_audio([local_cleanup])
                    if isinstance(exc, VoiceSynthesisError):
                        reason = exc.reason_code
                    elif str(exc) == "VOICE_INVALID_FORMAT":
                        reason = "VOICE_FORMAT_UNSUPPORTED"
                    elif str(exc) == "VOICE_TOO_LARGE":
                        reason = "VOICE_TOO_LARGE"
                    else:
                        reason = "VOICE_SYNTHESIS_FAILED"
                    self._update_expression(
                        claim["speech_id"],
                        media_state="fallback_text",
                        media_fallback_reason=reason,
                    )

        try:
            if (
                quote_id is None
                and emoji is None
                and voice is None
                and file_attachment is None
            ):
                payload = self.chain_factory(text)
            elif self.expression_chain_factory is not None:
                payload = self.expression_chain_factory(
                    text,
                    quote_id=quote_id,
                    emoji=emoji,
                    voice=voice,
                    file_attachment=file_attachment,
                )
            elif self.chain_factory is self._chain:
                payload = self._native_expression_chain(
                    text,
                    quote_id=quote_id,
                    emoji=emoji,
                    voice=voice,
                    file_attachment=file_attachment,
                )
            else:
                payload = {
                    "text": text,
                    "quote_id": quote_id,
                    "emoji": emoji,
                    "voice": voice,
                    "file_attachment": file_attachment,
                }
        except Exception:
            cleanup_temp_audio(cleanup_paths)
            raise
        meta = {
            "quote_id": quote_id,
            "has_media": has_media,
            "cleanup_paths": tuple(cleanup_paths),
        }
        return payload, meta

    def _mark_expression_submitted(self, speech_id, meta):
        if not meta:
            return
        updates = {}
        if meta.get("quote_id"):
            updates["quote_state"] = "quoted"
        if meta.get("has_media"):
            updates["media_state"] = "submitted"
        if updates:
            self._update_expression(speech_id, **updates)

    def _mark_expression_uncertain(self, speech_id, meta):
        if meta and meta.get("has_media"):
            self._update_expression(speech_id, media_state="uncertain")

    @staticmethod
    def _notice_chain(text, member):
        from astrbot.core.message.message_event_result import MessageChain

        chain = MessageChain()
        if member is not None:
            chain.at("用户", member)
        chain.message(text)
        chain.use_t2i_ = False
        chain.use_markdown_ = False
        return chain

    @staticmethod
    async def _send_onebot(platform, target, message, final_check):
        client = platform.get_client()
        final_check()
        if target.conversation_type == "group":
            return await client.send_group_msg(
                group_id=int(target.conversation_id),
                message=message,
                self_id=int(target.bot_account),
            )
        return await client.send_private_msg(
            user_id=int(target.conversation_id),
            message=message,
            self_id=int(target.bot_account),
        )

    @staticmethod
    def _can_use_onebot_native(platform, target: ScopeKey) -> bool:
        if (
            not target.bot_account.isdigit()
            or not target.conversation_id.isdigit()
            or target.conversation_type not in {"group", "private"}
        ):
            return False
        client = platform.get_client() if callable(getattr(platform, "get_client", None)) else None
        return (
            client is not None
            and callable(getattr(client, "send_group_msg", None))
            and callable(getattr(client, "send_private_msg", None))
        )

    @staticmethod
    async def _convert_onebot_standard_segment(part) -> list[dict] | None:
        kind = type(part).__name__
        host_event_cls = None
        base_comp_cls = None
        chain_cls = None
        try:
            from astrbot.core.message.components import BaseMessageComponent
            from astrbot.core.message.message_event_result import MessageChain
            from astrbot.core.platform.sources.aiocqhttp.aiocqhttp_message_event import (
                AiocqhttpMessageEvent,
            )

            host_event_cls = AiocqhttpMessageEvent
            base_comp_cls = BaseMessageComponent
            chain_cls = MessageChain
        except Exception:
            host_event_cls = None

        if (
            host_event_cls is not None
            and base_comp_cls is not None
            and chain_cls is not None
            and isinstance(part, base_comp_cls)
        ):
            try:
                converted = await host_event_cls._parse_onebot_json(chain_cls([part]))
                if converted:
                    return list(converted)
            except Exception:
                pass

        if kind == "Plain":
            text = getattr(part, "text", None)
            if isinstance(text, str) and text.strip():
                return [{"type": "text", "data": {"text": text}}]
            return []
        if kind == "Reply":
            reply_id = getattr(part, "id", None)
            if reply_id is None:
                return []
            return [{"type": "reply", "data": {"id": str(reply_id)}}]
        if kind == "At":
            qq = getattr(part, "qq", None)
            if qq is None:
                return []
            return [
                {"type": "at", "data": {"qq": str(qq)}},
                {"type": "text", "data": {"text": " "}},
            ]
        if kind == "AtAll":
            return [{"type": "at", "data": {"qq": "all"}}]
        if kind in {"Image", "Record"}:
            seg_type = "image" if kind == "Image" else "record"
            conv = getattr(part, "convert_to_base64", None)
            if callable(conv):
                try:
                    b64 = conv()
                    if inspect.isawaitable(b64):
                        b64 = await b64
                    if isinstance(b64, str) and b64:
                        return [{"type": seg_type, "data": {"file": f"base64://{b64}"}}]
                except Exception:
                    pass
            ref = getattr(part, "url", None) or getattr(part, "file", None)
            if isinstance(ref, str) and ref:
                return [{"type": seg_type, "data": {"file": ref}}]
            return None
        if kind == "Face":
            face_id = getattr(part, "id", None)
            if face_id is not None:
                return [{"type": "face", "data": {"id": str(face_id)}}]
            return None
        if kind == "Poke":
            target_id = part.target_id() if callable(getattr(part, "target_id", None)) else getattr(part, "id", None)
            data = {"type": str(getattr(part, "_type", "126") or "126")}
            if target_id:
                data["id"] = str(target_id)
            return [{"type": "poke", "data": data}]
        if kind == "Json":
            data = getattr(part, "data", None)
            if data is not None:
                return [{"type": "json", "data": {"data": data}}]
            return None
        to_dict_fn = getattr(part, "to_dict", None)
        if callable(to_dict_fn):
            try:
                res = to_dict_fn()
                if inspect.isawaitable(res):
                    res = await res
                if isinstance(res, dict) and "type" in res:
                    return [res]
            except Exception:
                pass
        to_camel_fn = getattr(part, "toDict", None)
        if callable(to_camel_fn):
            try:
                res = to_camel_fn()
                if isinstance(res, dict) and "type" in res:
                    return [res]
            except Exception:
                pass
        return None

    @classmethod
    async def _build_onebot_dispatch_steps(cls, payload) -> list[tuple[str, object]] | None:
        if isinstance(payload, str):
            if not payload:
                return None
            return [("message", [{"type": "text", "data": {"text": payload}}])]
        if isinstance(payload, list) and payload and all(
            isinstance(item, dict) and "type" in item for item in payload
        ):
            return [("message", list(payload))]
        chain = getattr(payload, "chain", None)
        if not isinstance(chain, (list, tuple)) or not chain:
            return None

        host_event_cls = None
        try:
            from astrbot.core.platform.sources.aiocqhttp.aiocqhttp_message_event import (
                AiocqhttpMessageEvent,
            )

            host_event_cls = AiocqhttpMessageEvent
        except Exception:
            host_event_cls = None

        steps: list[tuple[str, object]] = []
        buf: list[dict] = []

        def flush_buf():
            nonlocal buf
            if buf:
                steps.append(("message", list(buf)))
                buf = []

        for part in chain:
            if isinstance(part, dict) and "type" in part:
                buf.append(part)
                continue
            kind = type(part).__name__
            if kind == "File":
                flush_buf()
                file_data = None
                if host_event_cls is not None:
                    try:
                        seg_dict = await host_event_cls._from_segment_to_dict(part)
                        if isinstance(seg_dict, dict):
                            file_data = dict(seg_dict.get("data") or {})
                    except Exception:
                        file_data = None
                if file_data is None:
                    raw_file = getattr(part, "file", None) or getattr(part, "file_", None) or getattr(part, "url", "")
                    if isinstance(raw_file, str) and raw_file:
                        try:
                            p_obj = Path(raw_file)
                            if p_obj.is_absolute() and "://" not in raw_file:
                                raw_file = p_obj.as_uri()
                        except Exception:
                            pass
                    file_data = {
                        "file": raw_file or "",
                        "name": getattr(part, "name", "") or "file",
                    }
                steps.append(("file", file_data))
                continue
            if kind in {"Node", "Nodes"}:
                flush_buf()
                node_obj = part
                if kind == "Node":
                    try:
                        from astrbot.core.message.components import Nodes

                        node_obj = Nodes([part])
                    except Exception:
                        node_obj = part
                to_dict_fn = getattr(node_obj, "to_dict", None)
                nodes_payload = None
                if callable(to_dict_fn):
                    try:
                        res = to_dict_fn()
                        if inspect.isawaitable(res):
                            res = await res
                        if isinstance(res, dict):
                            nodes_payload = res.get("messages", res)
                    except Exception:
                        nodes_payload = None
                if nodes_payload is None and callable(getattr(node_obj, "toDict", None)):
                    try:
                        res = node_obj.toDict()
                        if isinstance(res, dict):
                            nodes_payload = res.get("messages", res)
                    except Exception:
                        nodes_payload = None
                if nodes_payload is None:
                    return None
                steps.append(("forward", nodes_payload))
                continue
            converted = await cls._convert_onebot_standard_segment(part)
            if converted is None:
                return None
            buf.extend(converted)
        flush_buf()
        return steps or None

    async def _send_onebot_native_or_event(
        self,
        *,
        selected,
        claim,
        event,
        payload,
        final_check,
        expr_meta,
    ):
        target = ScopeKey.parse(claim["scope"])
        platform = selected._platform()
        if self._can_use_onebot_native(platform, target):
            steps = await self._build_onebot_dispatch_steps(payload)
            if steps:
                try:
                    from aiocqhttp.exceptions import ActionFailed, ApiNotAvailable
                except Exception:  # pragma: no cover - fallback when aiocqhttp is absent
                    ActionFailed = type("_FallbackActionFailed", (Exception,), {})
                    ApiNotAvailable = type("_FallbackApiNotAvailable", (Exception,), {})

                client = platform.get_client()
                any_submitted = False
                captured_ids: list[str] = []
                for idx, (step_kind, data) in enumerate(steps):
                    try:
                        if idx == 0:
                            final_check()
                        if step_kind == "message":
                            if target.conversation_type == "group":
                                resp = await client.send_group_msg(
                                    group_id=int(target.conversation_id),
                                    message=data,
                                    self_id=int(target.bot_account),
                                )
                            else:
                                resp = await client.send_private_msg(
                                    user_id=int(target.conversation_id),
                                    message=data,
                                    self_id=int(target.bot_account),
                                )
                        elif step_kind == "file":
                            file_ref = data.get("file", "") if isinstance(data, dict) else ""
                            file_name = data.get("name", "") if isinstance(data, dict) else ""
                            if target.conversation_type == "group":
                                upload_fn = getattr(client, "upload_group_file", None)
                                if callable(upload_fn):
                                    resp = await upload_fn(
                                        group_id=int(target.conversation_id),
                                        file=file_ref,
                                        name=file_name,
                                        self_id=int(target.bot_account),
                                    )
                                else:
                                    resp = await self._send_onebot(
                                        platform,
                                        target,
                                        [{"type": "file", "data": data}],
                                        lambda: None,
                                    )
                            else:
                                upload_fn = getattr(client, "upload_private_file", None)
                                if callable(upload_fn):
                                    resp = await upload_fn(
                                        user_id=int(target.conversation_id),
                                        file=file_ref,
                                        name=file_name,
                                        self_id=int(target.bot_account),
                                    )
                                else:
                                    resp = await self._send_onebot(
                                        platform,
                                        target,
                                        [{"type": "file", "data": data}],
                                        lambda: None,
                                    )
                        else:  # "forward"
                            if target.conversation_type == "group":
                                fwd_fn = getattr(client, "send_group_forward_msg", None)
                                if callable(fwd_fn):
                                    resp = await fwd_fn(
                                        group_id=int(target.conversation_id),
                                        messages=data,
                                        self_id=int(target.bot_account),
                                    )
                                elif callable(getattr(client, "call_action", None)):
                                    resp = await client.call_action(
                                        "send_group_forward_msg",
                                        group_id=int(target.conversation_id),
                                        messages=data,
                                        self_id=int(target.bot_account),
                                    )
                                else:
                                    raise ApiNotAvailable("send_group_forward_msg")
                            else:
                                fwd_fn = getattr(client, "send_private_forward_msg", None)
                                if callable(fwd_fn):
                                    resp = await fwd_fn(
                                        user_id=int(target.conversation_id),
                                        messages=data,
                                        self_id=int(target.bot_account),
                                    )
                                elif callable(getattr(client, "call_action", None)):
                                    resp = await client.call_action(
                                        "send_private_forward_msg",
                                        user_id=int(target.conversation_id),
                                        messages=data,
                                        self_id=int(target.bot_account),
                                    )
                                else:
                                    raise ApiNotAvailable("send_private_forward_msg")
                        any_submitted = True
                        if isinstance(resp, dict) and resp.get("message_id") is not None:
                            mid = str(resp["message_id"]).strip()
                            if mid:
                                captured_ids.append(mid)
                        if idx + 1 < len(steps) and step_kind == "message":
                            await asyncio.sleep(0)
                    except Exception as exc:
                        if isinstance(exc, StoreError) and not any_submitted:
                            raise
                        if not any_submitted and isinstance(
                            exc, (ActionFailed, ApiNotAvailable, AttributeError)
                        ):
                            return self._not_applied(claim), False
                        self._mark_expression_uncertain(claim["speech_id"], expr_meta)
                        return (
                            Receipt(
                                command_id=("send-partial:" if any_submitted else "send-unknown:")
                                + claim["attempt_id"],
                                attempt_id=claim["attempt_id"],
                                scope=claim["scope"],
                                kind="unknown",
                                occurred_at=self.registry.clock(),
                                platform_message_id=captured_ids[0] if captured_ids else None,
                                extra_platform_message_ids=tuple(captured_ids[1:]),
                            ),
                            False,
                        )
                self._mark_expression_submitted(claim["speech_id"], expr_meta)
                keep_event = self._has_next_prepared_segment(claim)
                return (
                    Receipt(
                        command_id="send-result:" + claim["attempt_id"],
                        attempt_id=claim["attempt_id"],
                        scope=claim["scope"],
                        kind="submitted",
                        occurred_at=self.registry.clock(),
                        platform_message_id=captured_ids[0] if captured_ids else None,
                        extra_platform_message_ids=tuple(captured_ids[1:]),
                    ),
                    keep_event,
                )

        final_check()
        send_started = True
        try:
            await event.send(payload)
        except Exception:
            if send_started:
                self._mark_expression_uncertain(claim["speech_id"], expr_meta)
            raise
        self._mark_expression_submitted(claim["speech_id"], expr_meta)
        keep_event = self._has_next_prepared_segment(claim)
        return True, keep_event

    async def _send_share(self, claim, final_check):
        from aiocqhttp.exceptions import ActionFailed, ApiNotAvailable

        target = ScopeKey.parse(claim["scope"])
        try:
            platform = self.binding.for_scope(claim["scope"])._platform()
        except StoreError as error:
            raise StoreError("SOCIAL_TARGET_UNAVAILABLE") from error
        try:
            response = await self._send_onebot(
                platform,
                target,
                [{"type": "text", "data": {"text": claim["text"]}}],
                final_check,
            )
        except ApiNotAvailable as error:
            raise StoreError("SOCIAL_TARGET_UNAVAILABLE") from error
        except ActionFailed as error:
            raise StoreError("SOCIAL_TARGET_REJECTED") from error
        message_id = response.get("message_id")
        return Receipt(
            command_id="send-result:" + claim["attempt_id"],
            attempt_id=claim["attempt_id"],
            scope=claim["scope"],
            kind="submitted",
            occurred_at=self.registry.clock(),
            platform_message_id=str(message_id) if message_id is not None else None,
        )

    async def _send_interest_help(self, claim, final_check):
        from aiocqhttp.exceptions import ActionFailed, ApiNotAvailable
        from .qq_accounts import OneBotIngress

        target = ScopeKey.parse(claim["scope"])
        if target.conversation_type != "private":
            raise StoreError("INTEREST_HELP_ACTIVE_UNAVAILABLE")
        selected = (
            self.binding.for_scope(claim["scope"])
            if hasattr(self.binding, "for_scope")
            else self.binding
        )
        if (
            not isinstance(selected, OneBotIngress)
            or not target.bot_account.isdigit()
            or not target.conversation_id.isdigit()
        ):
            raise StoreError("INTEREST_HELP_ACTIVE_UNAVAILABLE")
        try:
            platform = selected._platform()
            response = await self._send_onebot(
                platform,
                target,
                [{"type": "text", "data": {"text": claim["text"]}}],
                final_check,
            )
        except (ApiNotAvailable, StoreError) as error:
            if isinstance(error, StoreError) and error.code in (
                "STALE_CONTEXT",
                "STALE_EXECUTOR",
                "KB_SPEECH_REVOKED",
                "MVP0_PROBE_SEND_LIMIT",
            ):
                raise
            raise StoreError("INTEREST_HELP_ACTIVE_UNAVAILABLE") from error
        except ActionFailed as error:
            raise StoreError("INTEREST_HELP_REJECTED") from error
        message_id = response.get("message_id") if isinstance(response, dict) else None
        return Receipt(
            command_id="send-result:" + claim["attempt_id"],
            attempt_id=claim["attempt_id"],
            scope=claim["scope"],
            kind="submitted",
            occurred_at=self.registry.clock(),
            platform_message_id=str(message_id) if message_id is not None else None,
        )

    def _observed_target(self, scope):
        from .host_channels import HostChannelIngress, matches_session
        from .qq_accounts import OneBotIngress

        if not hasattr(self.binding, "for_scope"):
            return None
        try:
            selected = self.binding.for_scope(scope)
            key = ScopeKey.parse(scope)
            row = self.repository.connection.execute(
                "SELECT c.session_origin FROM yy_channel_sessions c "
                "JOIN yy_evidence e ON e.id=c.evidence_id AND e.scope=c.scope AND e.status='active' "
                "AND e.kind='message' AND e.source_type='adapter' AND e.visibility IN ('scope','public') "
                "JOIN yy_m3x_routes r ON r.evidence_id=e.id AND r.scope=c.scope AND r.account_id=c.account_id "
                "WHERE c.scope=?", (scope,),
            ).fetchone()
            if row is None or not matches_session(row[0], key.platform_instance, key.conversation_type == "group"):
                return None
            if isinstance(selected, OneBotIngress):
                return (selected, key, row[0]) if getattr(selected._platform(), "get_client", None) else None
            if isinstance(selected, HostChannelIngress) and selected.can_send_to(row[0]):
                return selected, key, row[0]
        except (StoreError, ValueError):
            return None
        return None

    def can_send_observed(self, scope):
        return self._observed_target(scope) is not None

    def _not_applied(self, claim):
        return Receipt(
            command_id="no-submission:" + claim["attempt_id"],
            attempt_id=claim["attempt_id"], scope=claim["scope"],
            kind="not_applied", occurred_at=self.registry.clock(),
        )

    async def _send_observed(self, claim, final_check):
        from .qq_accounts import OneBotIngress

        route = self._observed_target(claim["scope"])
        if route is None:
            return self._not_applied(claim)
        selected, key, session_origin = route
        if isinstance(selected, OneBotIngress):
            platform = selected._platform()
            parts = [{"type": "text", "data": {"text": claim["text"]}}]
            from aiocqhttp.exceptions import ActionFailed, ApiNotAvailable

            try:
                result = await self._send_onebot(platform, key, parts, final_check)
            except (ActionFailed, ApiNotAvailable):
                return self._not_applied(claim)
            message_id = result.get("message_id") if isinstance(result, dict) else None
            return Receipt(
                command_id="native-submission:" + claim["attempt_id"],
                attempt_id=claim["attempt_id"], scope=claim["scope"], kind="submitted",
                occurred_at=self.registry.clock(),
                platform_message_id=str(message_id) if message_id is not None else None,
            )
        final_check()
        # AstrBot only reports platform lookup. The explicit False case means
        # no matching adapter was called, while True carries no platform receipt.
        found = await self.binding.context.send_message(session_origin, self.chain_factory(claim["text"]))
        return self._not_applied(claim) if found is False else None

    async def send(self, claim, final_check):
        from .host_channels import HostChannelIngress

        selected = self.binding.for_scope(claim["scope"]) if hasattr(self.binding, "for_scope") else self.binding
        if claim.get("channel_handoff") or claim.get("person_verification"):
            return await self._send_observed(claim, final_check)
        if isinstance(selected, HostChannelIngress) and claim["purpose"] != "direct":
            if claim["purpose"] == "proactive" and not claim.get("social_share"):
                return await self._send_observed(claim, final_check)
            return self._not_applied(claim)
        if claim.get("social_share"):
            return await self._send_share(claim, final_check)
        if claim.get("interest_help"):
            return await self._send_interest_help(claim, final_check)
        if claim["purpose"] == "service_notification":
            target = ScopeKey.parse(claim["scope"])
            row = self.repository.connection.execute(
                "SELECT recipient_external_id FROM yy_reminders WHERE speech_id=? AND scope=? UNION ALL SELECT recipient_external_id FROM yy_user_task_delivery WHERE speech_id=? AND scope=?",
                (
                    claim["speech_id"],
                    claim["scope"],
                    claim["speech_id"],
                    claim["scope"],
                ),
            ).fetchone()
            if (
                row is None
                or target.conversation_type not in {"group", "private"}
                or not callable(getattr(self.binding.context, "send_message", None))
            ):
                raise StoreError("REMINDER_NOT_ACTIVE")
            platform = (
                self.binding.for_scope(claim["scope"])._platform()
                if hasattr(self.binding, "for_scope")
                else self.binding._platform()
            )
            if hasattr(self.binding, "for_scope"):
                from .qq_accounts import OneBotIngress

                selected = self.binding.for_scope(claim["scope"])
                if isinstance(selected, OneBotIngress):
                    if (
                        not target.bot_account.isdigit()
                        or not target.conversation_id.isdigit()
                    ):
                        raise StoreError("REMINDER_ROUTE_UNAVAILABLE")
                    message = []
                    if target.conversation_type == "group" and row[0]:
                        if not str(row[0]).isdigit():
                            raise StoreError("REMINDER_ROUTE_UNAVAILABLE")
                        message.append({"type": "at", "data": {"qq": str(row[0])}})
                    message.append({"type": "text", "data": {"text": claim["text"]}})
                    response = await self._send_onebot(platform, target, message, final_check)
                    message_id = response.get("message_id") if isinstance(response, dict) else None
                    if message_id is not None:
                        return Receipt(
                            command_id="send-result:" + claim["attempt_id"],
                            attempt_id=claim["attempt_id"],
                            scope=claim["scope"],
                            kind="submitted",
                            occurred_at=self.registry.clock(),
                            platform_message_id=str(message_id),
                        )
                    return True
            if target.conversation_type == "group":
                # The native adapter strips the prefix before the last underscore.
                # Refuse an ambiguous target rather than accidentally rerouting it.
                if "_" in target.conversation_id or not callable(
                    getattr(platform, "remember_session_scene", None)
                ):
                    raise StoreError("REMINDER_ROUTE_UNAVAILABLE")
                platform.remember_session_scene(target.conversation_id, "group")
            final_check()
            member = row[0] if target.conversation_type == "group" else None
            return await self.binding.context.send_message(
                self.session_factory(target),
                self.notice_chain_factory(claim["text"], member),
            )
        if claim["purpose"] == "proactive" and hasattr(self.binding, "for_scope"):
            from .qq_accounts import OneBotIngress

            selected = self.binding.for_scope(claim["scope"])
            if isinstance(selected, OneBotIngress):
                row = self.repository.connection.execute(
                    "SELECT r.source_id FROM yy_speeches s JOIN yy_jobs j ON j.scope=s.scope AND j.dedup_key=s.cause_id JOIN yy_m3x_routes r ON r.evidence_id=j.payload_ref WHERE s.id=? AND s.scope=?",
                    (claim["speech_id"], claim["scope"]),
                ).fetchone()
                event = self.registry.get(claim["scope"], row[0]) if row else None
                if event is None or not selected.owns(event):
                    raise StoreError("M3X_NATIVE_EVENT_LOST")
                keep_event = False
                expr_meta = None
                try:
                    payload, expr_meta = await self._prepare_outbound_payload(
                        claim, event=event
                    )
                    outcome, keep_event = await self._send_onebot_native_or_event(
                        selected=selected,
                        claim=claim,
                        event=event,
                        payload=payload,
                        final_check=final_check,
                        expr_meta=expr_meta,
                    )
                    return outcome
                finally:
                    if expr_meta and expr_meta.get("cleanup_paths"):
                        cleanup_temp_audio(expr_meta["cleanup_paths"])
                    if not keep_event:
                        self.registry.events.pop((claim["scope"], row[0]), None)
        if claim["purpose"] == "proactive":
            target = ScopeKey.parse(claim["scope"])
            if target.conversation_type != "group" or not callable(
                getattr(self.binding.context, "send_message", None)
            ):
                raise StoreError("M4_ACTIVE_UNAVAILABLE")
            (
                self.binding.for_scope(claim["scope"])
                if hasattr(self.binding, "for_scope")
                else self.binding
            )._platform()
            payload, expr_meta = await self._prepare_outbound_payload(claim)
            send_started = False
            try:
                final_check()
                send_started = True
                sent = await self.binding.context.send_message(
                    self.session_factory(target), payload
                )
                self._mark_expression_submitted(claim["speech_id"], expr_meta)
                return sent
            except Exception:
                if send_started:
                    self._mark_expression_uncertain(claim["speech_id"], expr_meta)
                raise
            finally:
                if expr_meta and expr_meta.get("cleanup_paths"):
                    cleanup_temp_audio(expr_meta["cleanup_paths"])
        row = self.repository.connection.execute(
            "SELECT r.source_id, r.evidence_id FROM yy_speeches s JOIN yy_jobs j ON j.scope=s.scope AND j.dedup_key=s.cause_id JOIN yy_m3x_routes r ON r.evidence_id=j.payload_ref WHERE s.id=? AND s.scope=?",
            (claim["speech_id"], claim["scope"]),
        ).fetchone()
        if row is None:
            raise StoreError("M3X_ROUTE_REQUIRED")
        key = (claim["scope"], row[0])
        keep_event = False
        expr_meta = None
        send_started = False
        try:
            event = self.registry.get(*key)
            if event is None or not self.binding.owns(event):
                return self._not_applied(claim)
            resolved = self.binding.resolve(event)
            from ..group_observation import classify_group_direct_address, is_reply_to_bot
            from .qq_accounts import OneBotIngress

            directed_ok = bool(resolved and resolved["directed"]) or (
                resolved is not None
                and self.repository is not None
                and is_reply_to_bot(
                    self.repository.connection, claim["scope"], row["evidence_id"]
                )
            )
            if not directed_ok and resolved is not None and self.repository is not None:
                route_dir = self.repository.connection.execute(
                    "SELECT directed FROM yy_input_routes WHERE evidence_id=?",
                    (row["evidence_id"],),
                ).fetchone()
                if route_dir is not None and route_dir["directed"]:
                    m3x_route = resolved.get("m3x_route") or {}
                    at_targets = [
                        str(getattr(part, "qq", "") or "")
                        for part in event.get_messages()
                        if type(part).__name__ == "At"
                    ]
                    self_id = str(getattr(event, "get_self_id", lambda: "")() or "")
                    mentions_other_only = bool(at_targets and self_id not in at_targets)
                    cls_res = classify_group_direct_address(
                        self.repository.connection,
                        claim["scope"],
                        text=resolved.get("text") or "",
                        reply_to=m3x_route.get("reply_to"),
                        reply_to_self=bool(m3x_route.get("reply_to_self")),
                        actor_kind=resolved["actor"].kind,
                        actor_id=resolved["actor"].account_id,
                        already_directed=False,
                        allows_proactive=True,
                        mentions_other_only=mentions_other_only,
                    )
                    directed_ok = bool(cls_res["directed"])
            if (
                not resolved
                or resolved["scope"] != claim["scope"]
                or resolved["external_id"] != row[0]
                or not directed_ok
            ):
                raise StoreError("SCOPE_DENIED")
            payload, expr_meta = await self._prepare_outbound_payload(
                claim, event=event
            )
            if isinstance(selected, OneBotIngress):
                outcome, keep_event = await self._send_onebot_native_or_event(
                    selected=selected,
                    claim=claim,
                    event=event,
                    payload=payload,
                    final_check=final_check,
                    expr_meta=expr_meta,
                )
                return outcome
            final_check()
            send_started = True
            await event.send(payload)
            self._mark_expression_submitted(claim["speech_id"], expr_meta)
            keep_event = self._has_next_prepared_segment(claim)
        except Exception:
            if send_started:
                self._mark_expression_uncertain(claim["speech_id"], expr_meta)
            raise
        finally:
            if expr_meta and expr_meta.get("cleanup_paths"):
                cleanup_temp_audio(expr_meta["cleanup_paths"])
            if not keep_event:
                self.registry.events.pop(key, None)
        return None if isinstance(selected, HostChannelIngress) else True
