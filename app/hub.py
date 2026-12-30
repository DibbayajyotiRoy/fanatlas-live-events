"""In-process fan-out to SSE subscribers."""
import asyncio


class Hub:
    def __init__(self) -> None:
        self._subscribers: dict[str, set[asyncio.Queue]] = {}

    def subscribe(self, match_id: str) -> asyncio.Queue:
        queue = asyncio.Queue(maxsize=256)
        self._subscribers.setdefault(match_id, set()).add(queue)
        return queue

    def unsubscribe(self, match_id: str, queue: asyncio.Queue) -> None:
        queues = self._subscribers.get(match_id, set())
        queues.discard(queue)
        if not queues:
            self._subscribers.pop(match_id, None)

    def publish(self, match_id: str, event: dict) -> None:
        # copy: dropping a subscriber changes the set
        for queue in list(self._subscribers.get(match_id, ())):
            try:
                queue.put_nowait(event)  # never wait for a slow listener
            except asyncio.QueueFull:
                # Drop it and end its stream. It reconnects with Last-Event-ID and
                # replays from Postgres, so nothing is lost.
                self.unsubscribe(match_id, queue)
                while not queue.empty():
                    queue.get_nowait()
                queue.put_nowait(None)
