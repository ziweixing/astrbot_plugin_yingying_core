"""Drive the existing gateway without a native agent or event object."""

from ..contracts import ModelRequest, ModelResult
from ..model_gateway import DECISION_PROFILE
from ..store import StoreError
from ..temporal_media import observation_tools_allowed


class DurableEventRegistry:
    """Recover eligible input jobs from their committed evidence after restart."""

    def __init__(self):
        self.events = {}

    @staticmethod
    def has_job(job, repository) -> bool:
        """Require an active source in the exact job scope."""
        return (
            repository.connection.execute(
                "SELECT 1 FROM yy_evidence WHERE id=? AND scope=? AND status='active'",
                (job["payload_ref"], job["scope"]),
            ).fetchone()
            is not None
        )

    @staticmethod
    def release_terminal(_job, _repository) -> None:
        """Keep no transient native event references."""


class PluginConversationRunner:
    """Admit only the finite MVP0 budgeted HTTP path.

    Args:
        max_http_attempts: Global persisted probe attempt ceiling.
    """

    def __init__(self, max_http_attempts: int):
        self.max_http_attempts = max_http_attempts

    async def __call__(
        self, request: ModelRequest, gateway, *, admission_check=None
    ) -> ModelResult:
        """Call the one shared gateway; never reserve a second time."""
        if (
            request.profile
            not in (
                "m2-chat-v1"
                if getattr(gateway.adapter, "memory_enabled", False)
                else "mvp0-v1",
                "m4-chat-v1",
                DECISION_PROFILE,
            )
            or (
                request.packet.tools
                and not (
                    gateway.adapter.memory_enabled
                    or gateway.adapter.knowledge_enabled
                    or observation_tools_allowed(gateway.adapter, request.packet.tools)
                )
            )
            or request.streaming
            or getattr(gateway.adapter, "global_attempt_limit", None)
            != self.max_http_attempts
        ):
            raise StoreError("MVP0_MODEL_REQUEST_DISABLED")
        return await gateway.invoke(request, admission_check=admission_check)
