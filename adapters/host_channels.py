"""Authorized non-QQ AstrBot events and observed session routes."""

from ..contracts import Actor, ScopeKey
from ..person import AccountKey
from ..store import StoreError


class HostChannelIngress:
    def __init__(self, context, account):
        self.context, self.account = context, account

    def _platform(self):
        platform = self.context.get_platform_inst(self.account.platform_instance)
        meta = platform.meta() if platform is not None else None
        if not meta or (meta.id, meta.name) != (self.account.platform_instance, self.account.adapter):
            raise StoreError("CHANNEL_ACCOUNT_UNAVAILABLE")
        return platform

    def _self_id(self, platform):
        if self.account.adapter == "weixin_oc":
            return getattr(platform, "account_id", None)
        if self.account.adapter == "lark":
            return getattr(platform, "bot_open_id", None)
        return getattr(platform, "bot_self_id", None)

    def capabilities(self):
        return {
            "adapter_name": "unknown",
            "receive": True,
            "passive_send": True,
            "active_send": self.account.active_send,
            "proactive_group_send": bool(self.account.m4_groups),
            "persistent_reply_verified": False,
            "platform_deadline_verified": False,
            "send_fence_verified": False,
            "reliable_receipt": False,
            "host_may_retry_or_fallback": True,
            "multi_segment_direct": False,
            "native_quote": False,
            "file_attachment": False,
            "emoji_image": False,
            "voice_record": False,
            "max_text_chars": 4096,
            "max_total_chars": 4096,
        }

    def owns(self, event):
        if event.get_platform_id() != self.account.platform_instance:
            return False
        platform = self._platform()
        kind = event.get_message_type().name
        if kind not in {"FRIEND_MESSAGE", "GROUP_MESSAGE"}:
            return False
        allowed = self.account.allow_private if kind == "FRIEND_MESSAGE" else event.get_group_id() in self.account.groups
        self_id = event.get_self_id()
        expected_event_id = self.account.platform_instance if self.account.adapter == "weixin_oc" else self.account.self_account
        return bool(
            allowed and event.get_platform_name() == self.account.adapter
            and self_id == expected_event_id and self._self_id(platform) == self.account.self_account
        )

    def resolve(self, event):
        if not self.owns(event):
            return None
        sender = event.get_sender_id()
        if sender in {self.account.self_account, event.get_self_id()}:
            return None
        message_id = event.message_obj.message_id
        group = event.get_message_type().name == "GROUP_MESSAGE"
        target = event.get_group_id() if group else sender
        if not sender or not target or message_id is None or not str(message_id).strip():
            raise StoreError("UNTRUSTED_IDENTITY")
        session_origin = event.unified_msg_origin
        if not matches_session(session_origin, self.account.platform_instance, group):
            raise StoreError("UNTRUSTED_IDENTITY")
        parts = event.get_messages()
        reply = next((item for item in parts if type(item).__name__ == "Reply"), None)
        return {
            "scope": str(ScopeKey(self.account.platform_instance, self.account.self_account, "group" if group else "private", target)),
            "actor": Actor(platform_instance=self.account.platform_instance, account_id=sender, kind="member"),
            "external_id": str(message_id),
            "text": event.get_message_str(),
            "directed": not group or any(
                type(item).__name__ == "At" and str(item.qq) == event.get_self_id()
                for item in parts
            ),
            "images": tuple((index, item) for index, item in enumerate(parts) if type(item).__name__ == "Image"),
            "media": tuple((index, item) for index, item in enumerate(parts) if type(item).__name__ in {"Video", "Record"}),
            "m3x_route": {
                "account": AccountKey(self.account.adapter, self.account.platform_instance, self.account.self_account, "group_member" if group else "user", target if group else "", sender),
                "source_id": str(message_id),
                "target": target,
                "binding_revision": 1,
                "deadline": None,
                "platform": self.account.adapter,
                "adapter": self.account.adapter,
                "display_name": event.get_sender_name(),
                "reply_to": str(reply.id) if reply and reply.id else None,
                "reply_to_self": bool(reply and str(reply.sender_id) == event.get_self_id()),
                "session_origin": session_origin,
            },
        }

    def can_send_to(self, session_origin):
        if not self.account.active_send:
            return False
        try:
            platform = self._platform()
        except StoreError:
            return False
        return bool(self._self_id(platform) == self.account.self_account
                    and callable(getattr(self.context, "send_message", None))
                    and callable(getattr(platform, "send_by_session", None))
                    and session_origin)


def matches_session(origin, instance, group):
    if not isinstance(origin, str) or len(origin) > 2048:
        return False
    parts = origin.split(":", 2)
    kind = "GroupMessage" if group else "FriendMessage"
    return len(parts) == 3 and parts[:2] == [instance, kind] and bool(parts[2].strip())
