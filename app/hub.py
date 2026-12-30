"""In-process fan-out to SSE subscribers."""

import asyncio
import logging
import time

log = logging.getLogger("uvicorn.error")


class Hub:
    def __init__(self) -> None:
        self._subscribers: dict[str, set[asyncio.Queue]] = {}
        self.synced_at = time.monotonic()  # last time the tailer had published the log to its end
        self.progress_at = self.synced_at  # last time the tailer read or published anything

    def count(self) -> int:
        return sum(map(len, self._subscribers.values()))

    def subscribe(self, match_id: str) -> asyncio.Queue:
        queue = asyncio.Queue(maxsize=256)
        self._subscribers.setdefault(match_id, set()).add(queue)
        return queue

    def unsubscribe(self, match_id: str, queue: asyncio.Queue) -> None:
        queues = self._subscribers.get(match_id, set())
        queues.discard(queue)
        if not queues:
            self._subscribers.pop(match_id, None)

    def publish(self, match_id: str, item: object) -> None:
        # copy: dropping a subscriber changes the set
        for queue in list(self._subscribers.get(match_id, ())):
            try:
                queue.put_nowait(item)  # never wait for a slow listener
            except asyncio.QueueFull:
                # Drop it and end its stream. It reconnects with Last-Event-ID and
                # replays from Postgres, so nothing is lost.
                self.unsubscribe(match_id, queue)
                log.warning("dropped slow listener match=%r", match_id)
                while not queue.empty():
                    queue.get_nowait()
                queue.put_nowait(None)

    def broadcast(self, item: object) -> None:
        """To every subscriber, skipping full queues: missing a heartbeat is no reason to drop one."""
        for queues in self._subscribers.values():
            for queue in queues:
                if not queue.full():
                    queue.put_nowait(item)
