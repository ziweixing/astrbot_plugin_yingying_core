"""Check priority policy and persistent fencing independently of platform capability."""

import pytest
from astrbot_plugin_yingying_core.scheduler import Scheduler
from astrbot_plugin_yingying_core.store import Repository, StoreError


def test_priority_aging_and_imminent_commitment_never_starve_safety(tmp_path):
    repo = Repository(tmp_path / "priority.db")
    repo.migrate(now_ms=0)
    clock = [0]
    queue = Scheduler(repo, lambda: clock[0])
    try:
        for key, priority, expiry in [
            ("explore", 60, None),
            ("direct", 10, None),
            ("promise", 20, 72050000),
            ("safety", 0, None),
        ]:
            queue.offer(
                command_id=key,
                scope="fixture/bot/group/A",
                kind="fixture",
                dedup_key=key,
                payload_ref=key,
                priority=priority,
                due_at=0,
                expires_at=expiry,
            )
        clock[0] = 72000000
        claimed = []
        for _ in range(4):
            job = queue.claim("worker", kinds=("fixture",))
            claimed.append(job["payload_ref"])
            queue.finish(job)
        assert claimed == ["safety", "promise", "direct", "explore"]
        # After one hour, priority 40 reaches 38 and wins over new priority 39.
        clock[0] = 0
        queue.offer(
            command_id="old",
            scope="fixture/bot/group/A",
            kind="fixture",
            dedup_key="old",
            payload_ref="old",
            priority=40,
            due_at=0,
        )
        clock[0] = 3600000
        queue.offer(
            command_id="new",
            scope="fixture/bot/group/A",
            kind="fixture",
            dedup_key="new",
            payload_ref="new",
            priority=39,
            due_at=0,
        )
        assert queue.claim("worker", kinds=("fixture",))["payload_ref"] == "old"
    finally:
        repo.close()


def test_expired_job_and_resource_fences_reject_old_completion(tmp_path):
    repo = Repository(tmp_path / "fence.db")
    repo.migrate(now_ms=0)
    clock = [0]
    queue = Scheduler(repo, lambda: clock[0])
    try:
        queue.offer(
            command_id="job",
            scope="fixture/bot/group/A",
            kind="fixture",
            dedup_key="job",
            payload_ref="ref",
            priority=10,
            due_at=0,
        )
        old = queue.claim("old", ttl_ms=10, kinds=("fixture",))
        resource = queue.acquire("conversation:fixture/bot/group/A", "old", ttl_ms=10)
        clock[0] = 11
        new = queue.claim("new", ttl_ms=10, kinds=("fixture",))
        replacement = queue.acquire(resource["resource"], "new", ttl_ms=10)
        assert new["fence"] > old["fence"] and replacement["fence"] > resource["fence"]
        with pytest.raises(StoreError, match="STALE_EXECUTOR"):
            queue.finish(old)
        with pytest.raises(StoreError, match="STALE_EXECUTOR"):
            queue.validate(resource)
        queue.release(resource)
        queue.validate(replacement)
        queue.finish(new)
    finally:
        repo.close()
