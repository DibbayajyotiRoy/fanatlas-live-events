"""Open N listeners on a fresh match, post K events, report delivery latency. Stdlib only.

python loadtest.py --listeners 1000 --token <INGEST_TOKEN>

The server needs MAX_LISTENERS >= N. Events are stored under a match id starting with "load-".
"""

import argparse
import asyncio
import gc
import json
import os
import resource
import socket
import sys
import time
import urllib.request
import uuid
from urllib.parse import urlsplit

PER_SOURCE = 10_000  # of about 28k ports per source address; the rest is room for ones in TIME_WAIT


class Listener(asyncio.Protocol):
    def __init__(self, request: bytes, events: int) -> None:
        self.request, self.events = request, events
        self.buffer, self.got = b"", []  # got: (seq, arrival time)
        loop = asyncio.get_running_loop()
        self.ready, self.done = loop.create_future(), loop.create_future()

    def connection_made(self, transport):
        transport.write(self.request)

    def data_received(self, data):
        now = time.monotonic()
        *lines, self.buffer = (self.buffer + data).split(b"\n")
        for line in lines:  # chunk sizes and heartbeats match neither prefix
            if line.startswith(b"retry: ") and not self.ready.done():
                self.ready.set_result(line != b"retry: 30000")  # 30000: refused, server is full
            elif line.startswith(b"id: "):
                self.got.append((int(line[4:]), now))
        if len(self.got) >= self.events and not self.done.done():
            self.done.set_result(True)

    def connection_lost(self, exc):
        for future in (self.ready, self.done):
            if not future.done():
                future.set_result(False)


def summary(seconds: list[float]) -> str:
    if not seconds:
        return "delivered to nobody"
    seconds = sorted(seconds)
    median, p99, worst = (seconds[int(q * (len(seconds) - 1))] * 1000 for q in (0.5, 0.99, 1))
    return f"{len(seconds)} deliveries, median {median:.0f} p99 {p99:.0f} max {worst:.0f} ms"


def post(url: str, token: str, number: int) -> tuple[int, float]:
    """Post one event; returns its seq and when the request started."""
    event = {"id": str(number), "type": "corner", "occurred_at": "2027-01-04T14:00:00Z"}
    headers = {"Authorization": f"Bearer {token}", "Content-Type": "application/json"}
    request = urllib.request.Request(url, json.dumps(event).encode(), headers)
    posted = time.monotonic()
    with urllib.request.urlopen(request, timeout=30) as response:
        return json.load(response)["seq"], posted


async def run(args) -> None:
    url, match = urlsplit(args.url), f"load-{uuid.uuid4().hex[:8]}"
    request = f"GET /matches/{match}/stream HTTP/1.1\r\nHost: {url.netloc}\r\n\r\n".encode()
    spread = args.listeners > PER_SOURCE and socket.gethostbyname(url.hostname).startswith("127.")
    loop, gate = asyncio.get_running_loop(), asyncio.Semaphore(1000)  # do not overrun the accept queue

    async def connect(number):
        async with gate:
            source = (f"127.0.0.{1 + number // PER_SOURCE}", 0) if spread else None
            _, listener = await loop.create_connection(
                lambda: Listener(request, args.events), url.hostname, url.port, local_addr=source
            )
            await asyncio.wait_for(listener.ready, 60)
            return listener

    started = time.monotonic()
    listeners = await asyncio.gather(*map(connect, range(args.listeners)))
    connected = sum(listener.ready.result() for listener in listeners)
    print(f"{connected}/{args.listeners} listeners connected in {time.monotonic() - started:.1f} s")
    gc.freeze()  # a collection over this many objects would show up as delivery latency

    sent = {}  # seq -> when its POST started
    for number in range(args.events):
        await asyncio.sleep(1)
        # in a thread, so that arrivals are still being timestamped while the POST is in flight
        seq, posted = await asyncio.to_thread(post, f"{args.url}/matches/{match}/events", args.token, number)
        sent[seq] = posted
    await asyncio.wait([listener.done for listener in listeners], timeout=60)

    everything = []
    for seq, posted in sent.items():
        late = [at - posted for listener in listeners for s, at in listener.got if s == seq]
        everything += late
        print(f"seq {seq}: {summary(late)}")
    print(f"all events: {summary(everything)}")
    complete = sum([s for s, _ in listener.got] == list(sent) for listener in listeners)
    print(f"{complete}/{args.listeners} listeners got every event once, in order")
    if complete != args.listeners:
        sys.exit(1)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--listeners", type=int, required=True)
    parser.add_argument("--events", type=int, default=5)
    parser.add_argument("--url", default="http://127.0.0.1:8000")
    token = os.environ.get("INGEST_TOKEN")
    parser.add_argument("--token", default=token, required=not token, help="default: $INGEST_TOKEN")
    args = parser.parse_args()
    needed = args.listeners + 100
    if resource.getrlimit(resource.RLIMIT_NOFILE)[0] < needed:
        parser.error(f"run `ulimit -n {needed}` or higher first, here and in the server's shell")
    asyncio.run(run(args))


if __name__ == "__main__":
    main()
