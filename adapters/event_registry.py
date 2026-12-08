"""Hold bounded original native events only for live dialogue jobs."""

from ..store import StoreError


class EventRegistry:
    """Bind events to evidence identity without synthesizing events after restart.

    Args:
        clock: Runtime millisecond clock.
        capacity: Hard event count ceiling.
    """

    def __init__(self, clock, capacity=128):
        self.clock, self.capacity = clock, capacity
        self.events = {}

    def add(self, scope, external_id, event):
        """Retain a new identity without replacing an executing duplicate.

        Returns:
            Whether a new entry was allocated.
        """
        now = self.clock()
        for key, (_, expires) in tuple(self.events.items()):
            if expires <= now:
                self.events.pop(key)
        key = (scope, external_id)
        if key in self.events:
            return False
        if len(self.events) >= self.capacity:
            raise StoreError("MVP0_EVENT_CAPACITY")
        self.events[key] = (event, now + 120000)
        return True

    def has_job(self, job, repository):
        """Test current event availability for the job's exact evidence.

        Returns:
            Whether the original event remains locally available.
        """
        row = repository.connection.execute(
            "SELECT external_id FROM yy_evidence WHERE id=? AND scope=? AND status='active'",
            (job["payload_ref"], job["scope"]),
        ).fetchone()
        entry = self.events.get((job["scope"], row[0])) if row else None
        return entry is not None and entry[1] > self.clock()

    def resolve(self, request, repository):
        """Resolve a native call from its durable job, never from model text.

        Returns:
            Original native event or None.
        """
        job = repository.connection.execute(
            "SELECT * FROM yy_jobs WHERE id=? AND scope=?",
            (request.root_task, request.packet.scope),
        ).fetchone()
        if job is None or not self.has_job(job, repository):
            return None
        row = repository.connection.execute(
            "SELECT external_id FROM yy_evidence WHERE id=? AND scope=?",
            (job["payload_ref"], job["scope"]),
        ).fetchone()
        return self.events[(job["scope"], row[0])][0]

    def release_terminal(self, job, repository):
        """Release terminal jobs while retaining deferred work's native event."""
        row = repository.connection.execute(
            "SELECT j.state,e.external_id FROM yy_jobs j JOIN yy_evidence e ON e.id=j.payload_ref WHERE j.id=? AND j.scope=?",
            (job["id"], job["scope"]),
        ).fetchone()
        if row and row["state"] not in {"pending", "claimed"}:
            self.events.pop((job["scope"], row["external_id"]), None)
