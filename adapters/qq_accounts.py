"""Thin OneBot account binding and routing across configured QQ accounts."""

import json
import re

from ..contracts import Actor, ScopeKey
from ..person import AccountKey
from ..qq_mentions import extract_message_view
from ..store import StoreError

_SHARE_URL = re.compile(r"^https?://(b23\.tv|www\.bilibili\.com)/\S+$", re.I)


def _bilibili_share(part):
    """Extract one trusted Bilibili share card from a Json message part."""
    data = getattr(part, "data", None)
    if isinstance(data, str):
        if len(data) > 65536:
            return None
        try:
            data = json.loads(data)
        except ValueError:
            return None
    # The host Json component already parses its payload into a dict.
    if not isinstance(data, dict):
        return None
    obj = data
    meta = obj.get("meta")
    detail = meta.get("detail_1") if isinstance(meta, dict) else None
    detail = detail if isinstance(detail, dict) else {}
    url = detail.get("qqdocurl")
    if not isinstance(url, str) or not _SHARE_URL.match(url.strip()):
        return None
    title = detail.get("desc") or detail.get("title") or obj.get("prompt") or ""
    if not isinstance(title, str):
        title = ""
    card = {"url": url.strip()[:512], "title": title.strip()[:256]}
    return card if card["url"] else None


class OneBotIngress:
    @staticmethod
    def capabilities():
        return {
            "receive": True,
            "passive_send": True,
            "active_send": True,
            "proactive_group_send": True,
            "persistent_reply_verified": True,
            "platform_deadline_verified": False,
            "send_fence_verified": True,
            "reliable_receipt": True,
            "host_may_retry_or_fallback": False,
            "multi_segment_direct": True,
            "native_quote": True,
            "file_attachment": False,
            "emoji_image": True,
            "voice_record": True,
            "max_text_chars": 4096,
            "max_total_chars": 8192,
            "passive_window_ms": 300_000,
            "adapter_name": "aiocqhttp",
        }

    def __init__(self, context, account):
        self.context, self.account = context, account

    def _platform(self):
        platform = self.context.get_platform_inst(self.account.platform_instance)
        if platform is None:
            raise StoreError("MVP0_ACCOUNT_UNAVAILABLE")
        if (
            type(platform).__module__
            != "astrbot.core.platform.sources.aiocqhttp.aiocqhttp_platform_adapter"
            or platform.meta().id != self.account.platform_instance
        ):
            raise StoreError("UNTRUSTED_IDENTITY")
        return platform

    def owns(self, event):
        if (
            type(event).__module__
            != "astrbot.core.platform.sources.aiocqhttp.aiocqhttp_message_event"
            or type(event).__name__ != "AiocqhttpMessageEvent"
        ):
            return False
        if (
            event.get_platform_id() != self.account.platform_instance
            or event.get_self_id() != self.account.self_account
        ):
            return False
        kind = event.get_message_type().name
        if kind not in {"GROUP_MESSAGE", "FRIEND_MESSAGE"}:
            return False
        if kind == "FRIEND_MESSAGE" and not getattr(self.account, "allow_private", True):
            return False
        if kind == "GROUP_MESSAGE" and event.get_group_id() not in self.account.groups:
            return False
        if event.bot is not self._platform().get_client():
            raise StoreError("UNTRUSTED_IDENTITY")
        return True

    def resolve(self, event):
        if not self.owns(event):
            return None
        sender = event.get_sender_id()
        message_id = event.message_obj.message_id
        if message_id is None:
            raise StoreError("UNTRUSTED_IDENTITY")
        message_id = str(message_id)
        is_group = event.get_message_type().name == "GROUP_MESSAGE"
        target = event.get_group_id() if is_group else sender
        if not sender or not message_id or not target:
            raise StoreError("UNTRUSTED_IDENTITY")
        if str(sender) == str(self.account.self_account):
            return None
        parts = event.get_messages()
        directed = not is_group or any(
            type(p).__name__ == "At" and str(p.qq) == self.account.self_account
            for p in parts
        )
        message_view = extract_message_view(
            parts, self_id=str(self.account.self_account)
        )
        shares = tuple(
            card
            for card in (_bilibili_share(p) for p in parts if type(p).__name__ == "Json")
            if card is not None
        )
        text = event.get_message_str()
        if shares and not text.strip():
            # A bare card message still needs readable text for archiving.
            text = "；".join(
                f"[哔哩哔哩分享]《{card['title'] or '视频'}》 {card['url']}"
                for card in shares
            )
        scope = str(
            ScopeKey(
                self.account.platform_instance,
                self.account.self_account,
                "group" if is_group else "private",
                target,
            )
        )
        account = AccountKey(
            "qq",
            self.account.platform_instance,
            self.account.self_account,
            "user",
            "",
            sender,
        )
        return {
            "scope": scope,
            "actor": Actor(
                platform_instance=self.account.platform_instance,
                account_id=sender,
                kind="member",
            ),
            "external_id": message_id,
            "text": text,
            "directed": directed,
            "bilibili_shares": shares,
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
                "binding_revision": 1,
                "deadline": None,
                "platform": "qq",
                "adapter": "aiocqhttp",
                "onebot_friend": not is_group
                and event.message_obj.raw_message.get("sub_type") == "friend",
                "display_name": event.get_sender_name(),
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


class AccountIngress:
    def __init__(self, context_or_official, bindings):
        from .qq_official_inbound import OfficialQQIngress

        if isinstance(bindings, (list, tuple)) and not hasattr(context_or_official, "owns"):
            self.context = context_or_official
            self.bindings = tuple(bindings)
        else:
            self.context = context_or_official.context
            self.bindings = (context_or_official, *tuple(bindings))
        if not self.bindings:
            raise StoreError("MVP0_ACCOUNT_UNAVAILABLE")
        self.self_accounts = {
            b.application_id if isinstance(b, OfficialQQIngress) else b.account.self_account
            for b in self.bindings
            if isinstance(b, (OfficialQQIngress, OneBotIngress))
        }

    def for_scope(self, scope):
        key = ScopeKey.parse(scope)
        for binding in self.bindings:
            instance = (
                binding.platform_instance
                if hasattr(binding, "platform_instance")
                else binding.account.platform_instance
            )
            account = (
                binding.application_id
                if hasattr(binding, "application_id")
                else binding.account.self_account
            )
            if (key.platform_instance, key.bot_account) == (instance, account):
                return binding
        raise StoreError("SCOPE_DENIED")

    def account_statuses(self) -> list[dict]:
        from .qq_official_inbound import OfficialQQIngress

        statuses: list[dict] = []
        for binding in self.bindings:
            if isinstance(binding, OfficialQQIngress):
                platform_instance = binding.platform_instance
                adapter = "qq_official"
                account_id = binding.application_id
            elif isinstance(binding, OneBotIngress):
                platform_instance = binding.account.platform_instance
                adapter = "aiocqhttp"
                account_id = binding.account.self_account
            else:
                platform_instance = binding.account.platform_instance
                adapter = binding.account.adapter
                account_id = binding.account.self_account
            registered = False
            available = False
            reason = None
            try:
                platform = binding._platform()
                registered = True
                if isinstance(binding, OfficialQQIngress):
                    available = True
                elif isinstance(binding, OneBotIngress):
                    available = (
                        callable(getattr(platform, "get_client", None))
                        and platform.get_client() is not None
                    )
                    if not available:
                        reason = "MVP0_ACCOUNT_UNAVAILABLE"
                else:
                    available = binding._self_id(platform) == account_id
                    if not available:
                        reason = "CHANNEL_ACCOUNT_MISMATCH"
            except StoreError as error:
                reason = error.code
            statuses.append(
                {
                    "platform": platform_instance,
                    "adapter": adapter,
                    "account": account_id,
                    "registered": registered,
                    "available": available,
                    "reason": reason,
                }
            )
        return statuses

    def has_available_account(self) -> bool:
        return any(item["available"] for item in self.account_statuses())

    def _platform(self, scope=None):
        if scope is not None:
            return self.for_scope(scope)._platform()
        last_error = None
        for binding in self.bindings:
            try:
                return binding._platform()
            except StoreError as error:
                last_error = error
        if last_error is not None:
            raise last_error
        raise StoreError("MVP0_ACCOUNT_UNAVAILABLE")

    def owns(self, event):
        return any(binding.owns(event) for binding in self.bindings)

    def resolve(self, event):
        from .qq_official_inbound import OfficialQQIngress

        for binding in self.bindings:
            if binding.owns(event):
                if (
                    isinstance(binding, (OfficialQQIngress, OneBotIngress))
                    and event.get_sender_id() in self.self_accounts
                ):
                    return None
                return binding.resolve(event)
        return None
