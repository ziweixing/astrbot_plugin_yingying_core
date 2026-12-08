"""Resolve identity only from native adapter fields and explicit owned scopes."""

from ..contracts import Actor, ScopeKey
from ..store import StoreError


class AstrBotIngressBinding:
    """Bind verified text event capabilities; unknown rich formats fail closed.

    Args:
        scopes: Explicit configured ownership, not model-supplied targets.
    """

    def __init__(self, scopes: frozenset[str]):
        for scope in scopes:
            ScopeKey.parse(scope)
        self.scopes = scopes

    def owns(self, event) -> bool:
        """Check routing ownership before validating the owned message body.

        Returns:
            Whether native platform, bot and group/private target match.
        """
        kind = getattr(event.get_message_type(), "name", "")
        if kind not in {"GROUP_MESSAGE", "FRIEND_MESSAGE"}:
            return False
        try:
            return (
                str(
                    ScopeKey(
                        event.get_platform_id(),
                        event.get_self_id(),
                        "group" if kind == "GROUP_MESSAGE" else "private",
                        event.get_group_id()
                        if kind == "GROUP_MESSAGE"
                        else event.get_sender_id(),
                    )
                )
                in self.scopes
            )
        except (TypeError, ValueError):
            return False

    def resolve(self, event) -> dict | None:
        """Convert trusted native identifiers without using nicknames or body hashes.

        Args:
            event: AstrMessageEvent with adapter-parsed fields.

        Returns:
            Runtime input or None outside this deployment's owned scope.

        Raises:
            StoreError: Owned input lacks stable identity or a verified payload adapter.
        """
        platform, bot, sender = (
            event.get_platform_id(),
            event.get_self_id(),
            event.get_sender_id(),
        )
        if any(
            not isinstance(value, str) or not value for value in (platform, bot, sender)
        ):
            raise StoreError("UNTRUSTED_IDENTITY")
        kind = getattr(event.get_message_type(), "name", "")
        if kind not in {"GROUP_MESSAGE", "FRIEND_MESSAGE"}:
            raise StoreError("UNSUPPORTED_EVENT_KIND")
        conversation = event.get_group_id() if kind == "GROUP_MESSAGE" else sender
        scope = str(
            ScopeKey(
                platform,
                bot,
                "group" if kind == "GROUP_MESSAGE" else "private",
                conversation,
            )
        )
        if scope not in self.scopes:
            return None
        message_id = getattr(event.message_obj, "message_id", None)
        if not isinstance(message_id, str) or not message_id:
            raise StoreError("STABLE_EVENT_ID_REQUIRED")
        if any(
            type(part).__name__ not in {"Plain", "At", "AtAll"}
            for part in event.get_messages()
        ):
            raise StoreError("STRUCTURED_MESSAGE_REQUIRES_ADAPTER")
        return {
            "scope": scope,
            "actor": Actor(
                platform_instance=platform,
                account_id=sender,
                kind="bot" if sender == bot else "member",
            ),
            "external_id": message_id,
            "text": event.get_message_str(),
            "directed": kind == "FRIEND_MESSAGE"
            or any(
                type(part).__name__ == "At" and str(getattr(part, "qq", "")) == bot
                for part in event.get_messages()
            ),
        }
