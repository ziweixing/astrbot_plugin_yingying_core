"""QQ official inbound binding, with optional source version pins."""

import hashlib
import inspect
from pathlib import Path

from ..contracts import Actor, ScopeKey
from ..person import AccountKey
from ..qq_mentions import extract_message_view, has_trusted_official_self_mention
from ..store import StoreError


class OfficialQQIngress:
    @staticmethod
    def capabilities():
        return {
            "receive": True,
            "passive_send": True,
            "active_send": False,
            "proactive_group_send": True,
            "persistent_reply_verified": False,
            "platform_deadline_verified": False,
            "send_fence_verified": False,
            "reliable_receipt": False,
            "host_may_retry_or_fallback": True,
            "multi_segment_direct": True,
            "native_quote": False,
            "file_attachment": False,
            "emoji_image": True,
            "voice_record": False,
            "max_text_chars": 4096,
            "max_total_chars": 8192,
            "passive_window_ms": 300_000,
            "adapter_name": "qq_official",
        }

    def __init__(
        self,
        context,
        *,
        platform_instance,
        application_id,
        scope=None,
        binding_revision=1,
        allowed_groups=(),
        allow_private=True,
        adapter_sha256=None,
        event_sha256=None,
    ):
        if not isinstance(allowed_groups, tuple) or any(
            not isinstance(g, str) or not g.strip() for g in allowed_groups
        ):
            raise StoreError("UNTRUSTED_IDENTITY")
        if scope is not None:
            parsed = ScopeKey.parse(scope)
            if (
                parsed.platform_instance != platform_instance
                or parsed.bot_account != application_id
                or parsed.conversation_type != "group"
            ):
                raise StoreError("UNTRUSTED_IDENTITY")
            resolved_groups = frozenset(allowed_groups or (parsed.conversation_id,))
            resolved_scope = scope
        else:
            resolved_groups = frozenset(allowed_groups)
            resolved_scope = (
                str(ScopeKey(platform_instance, application_id, "group", allowed_groups[0]))
                if allowed_groups
                else None
            )
        if (
            not platform_instance
            or not application_id
            or application_id in {"qq_official", "unknown_selfid"}
            or type(binding_revision) is not int
            or binding_revision < 1
            or any(
                x is not None
                and (
                    not isinstance(x, str)
                    or len(x) != 64
                    or any(c not in "0123456789abcdef" for c in x)
                )
                for x in (adapter_sha256, event_sha256)
            )
        ):
            raise StoreError("UNTRUSTED_IDENTITY")
        self.context, self.platform_instance, self.application_id = (
            context,
            platform_instance,
            application_id,
        )
        self.scope, self.binding_revision = resolved_scope, binding_revision
        self.allowed_groups = resolved_groups
        self.allow_private = bool(allow_private)
        self.adapter_sha256, self.event_sha256 = adapter_sha256, event_sha256

    @staticmethod
    def _check_source(obj, expected):
        if expected is None:
            return
        try:
            path = inspect.getsourcefile(type(obj))
            if (
                not path
                or hashlib.sha256(Path(path).read_bytes()).hexdigest() != expected
            ):
                raise StoreError("M3X_API_VERSION_MISMATCH")
        except (OSError, TypeError) as error:
            raise StoreError("M3X_API_VERSION_MISMATCH") from error

    def _platform(self):
        platform = self.context.get_platform_inst(self.platform_instance)
        if platform is None:
            raise StoreError("MVP0_ACCOUNT_UNAVAILABLE")
        if (
            type(platform).__module__
            != "astrbot.core.platform.sources.qqofficial.qqofficial_platform_adapter"
            or str(getattr(platform, "appid", "")) != self.application_id
            or platform.meta().id != self.platform_instance
        ):
            raise StoreError("UNTRUSTED_IDENTITY")
        self._check_source(platform, self.adapter_sha256)
        return platform

    def owns(self, event):
        if (
            type(event).__module__
            != "astrbot.core.platform.sources.qqofficial.qqofficial_message_event"
            or type(event).__name__ != "QQOfficialMessageEvent"
        ):
            return False
        kind = getattr(event.get_message_type(), "name", "")
        if event.get_platform_id() != self.platform_instance or kind not in {
            "GROUP_MESSAGE",
            "FRIEND_MESSAGE",
        }:
            return False
        owned = (
            (kind == "FRIEND_MESSAGE" and getattr(self, "allow_private", True))
            or (kind == "GROUP_MESSAGE" and event.get_group_id() in self.allowed_groups)
        )
        if owned:
            platform = self._platform()
            if (
                not callable(getattr(platform, "get_client", None))
                or getattr(event, "bot", None) is not platform.get_client()
            ):
                raise StoreError("UNTRUSTED_IDENTITY")
            self._check_source(event, self.event_sha256)
        return owned

    def resolve(self, event):
        if not self.owns(event):
            return None
        sender, message_id = (
            event.get_sender_id(),
            getattr(event.message_obj, "message_id", None),
        )
        kind = getattr(event.get_message_type(), "name", "")
        is_group = kind == "GROUP_MESSAGE"
        target = event.get_group_id() if is_group else sender
        if not all(isinstance(x, str) and x for x in (sender, message_id, target)):
            raise StoreError("UNTRUSTED_IDENTITY")
        if sender == event.get_self_id() or sender == self.application_id:
            return None
        parts = event.get_messages()
        if any(
            type(part).__name__
            not in {"Plain", "At", "AtAll", "Reply", "Image", "Video", "Record"}
            for part in parts
        ):
            raise StoreError("STRUCTURED_MESSAGE_REQUIRES_ADAPTER")
        self_id = event.get_self_id()
        valid_self_id = isinstance(self_id, str) and bool(self_id)
        has_self_at = valid_self_id and any(
            type(p).__name__ == "At" and str(getattr(p, "qq", "")) == self_id
            for p in parts
        )
        host_woken = getattr(event, "is_at_or_wake_command", False) is True
        weak_self_mention = False
        weak_self_name = ""
        if is_group and valid_self_id and host_woken and not has_self_at:
            weak_self_mention, weak_self_name = has_trusted_official_self_mention(
                event, self_id
            )
        directed = (not is_group) or (
            valid_self_id and host_woken and (has_self_at or weak_self_mention)
        )
        message_view = extract_message_view(
            parts,
            self_id=self_id if valid_self_id else "",
            weak_self_mention=weak_self_mention,
            weak_self_name=weak_self_name,
        )
        account = AccountKey(
            "qq_official",
            self.platform_instance,
            self.application_id,
            "group_member_openid" if is_group else "user_openid",
            target if is_group else "",
            sender,
        )
        return {
            "scope": str(
                ScopeKey(
                    self.platform_instance,
                    self.application_id,
                    "group" if is_group else "private",
                    target,
                )
            ),
            "actor": Actor(
                platform_instance=self.platform_instance,
                account_id=sender,
                kind="member",
            ),
            "external_id": message_id,
            "text": event.get_message_str(),
            "directed": directed,
            "images": tuple(
                (position, part)
                for position, part in enumerate(parts)
                if type(part).__name__ == "Image"
            ),
            "media": tuple(
                (position, part)
                for position, part in enumerate(parts)
                if type(part).__name__ in {"Video", "Record"}
            ),
            "m3x_route": {
                "account": account,
                "source_id": message_id,
                "target": target,
                "binding_revision": self.binding_revision,
                "deadline": None,
                "platform": "qq",
                "adapter": "qq_official",
                "display_name": event.get_sender_name()
                if hasattr(event, "get_sender_name")
                else None,
                "session_origin": getattr(event, "unified_msg_origin", None),
                "reply_to": next(
                    (str(p.id) for p in parts if type(p).__name__ == "Reply"), None
                ),
                "reply_to_self": any(
                    type(p).__name__ == "Reply"
                    and str(p.sender_id) == str(event.get_self_id())
                    for p in parts
                    if type(p).__name__ == "Reply" and p.sender_id
                ),
                **({"message_view": message_view} if message_view is not None else {}),
            },
        }


class FixtureTransport:
    """Offline-only sink with no client, session, or network access."""

    def __init__(self):
        self.submissions = []
        self.before_check = None

    async def send(self, claim, final_check):
        if self.before_check is not None:
            callback, self.before_check = self.before_check, None
            callback()
        final_check()
        self.submissions.append((claim["scope"], claim["speech_id"], claim["text"]))
        return True
