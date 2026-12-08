"""One in-process, non-model subtitle reader using the existing execution protocol."""

from uuid import uuid4

from .bilibili_read import VideoTarget
from ..execution import ExecutorEvent, Submission
from ..store import StoreError


class SubtitleExecutor:
    protocol_version = 1
    uses_model = False

    def __init__(self, reader, verify_identity, expected_uid):
        self.reader, self.verify_identity, self.expected_uid = (
            reader,
            verify_identity,
            expected_uid,
        )
        self.events = {}

    async def submit(self, spec, dispatch_id):
        # Account verification is a separate trusted SDK call, never model text.
        uid = await self.verify_identity()
        if uid != self.expected_uid:
            raise StoreError("ACCOUNT_BINDING_CHANGED")
        target = VideoTarget.model_validate(spec.target)
        if spec.action != "read" or spec.arguments != {}:
            raise StoreError("ACTION_DENIED")
        run_id = "local-read:" + str(uuid4())
        try:
            observation = await self.reader.read(target)
            status, result = "succeeded", observation.model_dump(mode="json")
        except Exception:
            # A bounded read failure never becomes content or a retry request.
            status, result = "failed", None
        self.events[run_id] = ExecutorEvent(
            task_id=spec.task_id,
            remote_run_id=run_id,
            event_id="local-result:" + spec.task_id,
            seq=1,
            status=status,
            account_ref=spec.account_ref,
            account_identity=uid,
            target=spec.target,
            result=result,
        )
        return Submission(
            task_id=spec.task_id,
            dispatch_id=dispatch_id,
            remote_run_id=run_id,
            accepted=True,
        )

    async def poll(self, run_id, cursor):
        event = self.events.get(run_id)
        if event is None:
            raise StoreError("LOCAL_RESULT_LOST")
        return [event] if cursor == 0 else []
