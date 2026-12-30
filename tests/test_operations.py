"""What operators and long-lived listeners rely on: probes, heartbeats, limits, cleanup."""

import asyncio
import json
import os
import socket
import subprocess
import sys
import time
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from itertools import islice
from pathlib import Path

import asyncpg
import pytest
from conftest import DATABASE_URL, TOKEN, eventually
from test_api import GOAL, KICKOFF, ingest, listen

from app import main
from app.db import APPEND_LOCK
from app.hub import Hub
from app.serve import listening_socket


@contextmanager
def raw_stream(api, match, **request):
    """Open the stream and give an iterator over its SSE blocks, each a dict of its fields."""

    def blocks(response):
        block = {}
        for line in response.iter_lines():
            # heartbeats keep resetting the client's read timeout, so bound the whole stream
            assert time.monotonic() < deadline, "stream did not deliver in time"
            if line:
                field, value = line.split(": ", 1)
                block[field] = value
            else:
                yield block
                block = {}

    deadline = time.monotonic() + 10
    with api.stream("GET", f"{match}/stream", **request) as response:
        response.raise_for_status()
        yield blocks(response)


def next_event(blocks):
    return next(block for block in blocks if block.get("event") == "match_event")


@pytest.fixture
def hub(server):
    # The server notices a disconnect slightly later, so wait out the previous test's streams.
    assert eventually(lambda: main.app.state.hub.count() == 0)
    return main.app.state.hub


def test_readyz_counts_open_streams(api, match, hub):
    assert api.get("/healthz").json() == {"ok": True}

    response = api.get("/readyz")
    assert response.status_code == 200
    assert response.json()["ready"] is True
    assert response.json()["listeners"] == 0
    assert 0 <= response.json()["tail_age_s"] < 3  # the tailer polls every second

    with raw_stream(api, match) as blocks:
        next(blocks)  # the first block proves the stream is subscribed
        assert api.get("/readyz").json()["listeners"] == 1
    assert eventually(lambda: api.get("/readyz").json()["listeners"] == 0)


def test_stalled_log_reader_fails_readiness_but_not_liveness(api, monkeypatch):
    # Simulated: the probe is shown a hub that no tailer updates. Backdating the real hub would
    # race with the running tailer, which refreshes it at least once a second.
    stalled = Hub()
    stalled.progress_at = time.monotonic() - 6
    monkeypatch.setitem(main.app.state._state, "hub", stalled)  # setattr cannot undo on a State

    response = api.get("/readyz")
    assert (response.status_code, response.json()["ready"]) == (503, False)
    assert response.json()["tail_age_s"] >= 6
    assert api.get("/healthz").status_code == 200  # restarting the process would not help


def test_every_stream_starts_with_a_random_retry_delay(api, match):
    ingest(api, match, [KICKOFF])
    delays = []
    for _ in range(5):
        with raw_stream(api, match) as blocks:
            first = next(blocks)
            assert list(first) == ["retry"]  # comes before the stored event
            delays.append(int(first["retry"]))
    assert all(1000 <= delay <= 5000 for delay in delays)
    assert len(set(delays)) > 1


def test_idle_stream_sends_heartbeats_that_do_not_move_the_cursor(api, match):
    def assert_heartbeat(block):
        assert set(block) == {"event", "data"}  # in particular no id
        assert block["event"] == "heartbeat"
        body = json.loads(block["data"])
        assert 0 <= body["synced_age_s"] < 3

    with raw_stream(api, match) as blocks:
        next(blocks)  # retry
        assert_heartbeat(next(blocks))
        ingest(api, match, [KICKOFF])
        cursor = next_event(blocks)["id"]
        assert_heartbeat(next(blocks))

    with raw_stream(api, match, headers={"Last-Event-ID": cursor}) as blocks:
        next(blocks)  # retry
        assert_heartbeat(next(blocks))  # a replayed event would have come first
        ingest(api, match, [GOAL])
        assert int(next_event(blocks)["id"]) > int(cursor)


def test_listener_over_the_cap_is_told_to_retry_later(api, match, hub, monkeypatch):
    monkeypatch.setitem(main.app.state._state, "max_listeners", hub.count() + 2)
    with raw_stream(api, match) as first:
        next(first)
        with raw_stream(api, match) as second:
            next(second)

            refused = api.get(f"{match}/stream")  # returns only because the stream ends
            # 200, because EventSource never reconnects after any other status
            assert refused.status_code == 200
            assert refused.headers["content-type"].startswith("text/event-stream")
            assert refused.text == "retry: 30000\n\n"

            ingest(api, match, [KICKOFF])
            assert next_event(first)["id"] == next_event(second)["id"]

        assert eventually(lambda: hub.count() == 1)
        with raw_stream(api, match) as admitted:
            assert next_event(admitted)


async def append_batch(match, prefix, count, size):
    """Append many events in one transaction, the way ingest does; one request each is too slow."""
    conn = await asyncpg.connect(DATABASE_URL, timeout=3)
    try:
        async with conn.transaction():
            await conn.execute("SELECT pg_advisory_xact_lock($1)", APPEND_LOCK, timeout=5)
            await conn.execute(
                "INSERT INTO events (match_id, event_id, type, occurred_at, data, late) "
                "SELECT $1, $2 || n, 'x', now(), jsonb_build_object('pad', repeat('x', $3)), false "
                "FROM generate_series(1, $4::int) n",
                match.split("/")[-1],
                prefix,
                size,
                count,
            )
            await conn.execute("NOTIFY events")
    finally:
        await conn.close()


def test_listener_that_stops_reading_is_disconnected(server, hub, match):
    with socket.socket() as client:
        client.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 4096)  # fills up sooner
        client.settimeout(5)
        client.connect(server.servers[0].sockets[0].getsockname())
        client.sendall(f"GET {match}/stream HTTP/1.1\r\nHost: test\r\n\r\n".encode())
        assert client.recv(1024).startswith(b"HTTP/1.1 200")
        assert eventually(lambda: hub.count() == 1)
        # from here on the client stays connected but never reads again

        def connection():
            open_connections = list(server.server_state.connections)
            return next((c for c in open_connections if c.client == client.getsockname()), None)

        # 10 MB is more than the kernel buffers, 200 events fewer than the queue holds: send() blocks.
        asyncio.run(append_batch(match, "big", 200, 50_000))
        assert eventually(lambda: connection().flow.write_paused)
        time.sleep(0.3)
        assert connection().flow.write_paused  # still blocked, not just briefly behind

        asyncio.run(append_batch(match, "small", 250, 1))  # now overflow the 256-slot queue
        assert eventually(lambda: hub.count() == 0)  # the hub dropped it

        if not eventually(lambda: connection() is None, timeout=3):
            pytest.fail("dropped listener still holds its request task and socket after 3 s")


def test_ci_run_without_a_database_fails_instead_of_skipping():
    run = subprocess.run(
        [sys.executable, "-m", "pytest", "-q", "-p", "no:cacheprovider", "tests/test_api.py", "-k", "cursor"],
        cwd=Path(__file__).parent.parent,
        env={**os.environ, "CI": "1", "DATABASE_URL": "postgresql://nobody@127.0.0.1:1/none"},
        check=False,
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert run.returncode == 1, run.stdout
    assert "1 error" in run.stdout and "skipped" not in run.stdout


def test_heartbeats_between_events_neither_hide_nor_repeat_one(api, match):
    with raw_stream(api, match) as blocks:
        next(blocks)  # retry
        sent = []
        for number in range(10):
            [response] = ingest(api, match, [{**KICKOFF, "id": f"e{number}"}])
            sent.append(response.json()["seq"])
            time.sleep(0.1)  # a heartbeat falls into every second gap

        received = []
        while sent[-1] not in received:
            received.append(int(next(blocks).get("id", 0)))  # 0: a heartbeat
        assert "id" not in next(blocks)  # the last event is not repeated either
        assert received.count(0) >= 2
        assert [seq for seq in received if seq] == sent


def test_burst_larger_than_the_queue_does_not_drop_a_listener(api, match, hub, caplog):
    with listen(api, match) as events:
        assert eventually(lambda: hub.count() == 1)
        # One commit, so the log reader gets all 400 in one read. Separate requests arrive too
        # slowly to fill the 256-slot queue.
        asyncio.run(append_batch(match, "burst", 400, 1))
        received = list(islice(events, 400))  # one connection: `listen` never reconnects
        assert hub.count() == 1

    seqs = [event["seq"] for event in received]
    assert seqs == sorted(set(seqs))
    assert {event["id"] for event in received} == {f"burst{n}" for n in range(1, 401)}
    assert not [message for message in caplog.messages if "dropped slow listener" in message]


def test_readiness_holds_while_a_batch_takes_longer_than_the_stall_limit(api, match, hub, monkeypatch):
    def slow_sse(event, encode=main.sse):
        time.sleep(0.008)  # blocks the event loop, as fan-out to thousands of listeners would
        return encode(event)

    monkeypatch.setattr(main, "sse", slow_sse)
    monkeypatch.setattr(main, "STALE_SECONDS", 1.5)  # an idle reader is up to 1 s old
    with listen(api, match) as events, ThreadPoolExecutor() as pool:
        assert eventually(lambda: hub.count() == 1)
        asyncio.run(append_batch(match, "slow", 240, 1))
        started = time.monotonic()
        batch = pool.submit(lambda: list(islice(events, 240)))
        statuses, behind = [], []
        while not batch.done():
            statuses.append(api.get("/readyz").status_code)
            behind.append(time.monotonic() - hub.synced_at)
        assert len(batch.result()) == 240
        assert time.monotonic() - started > main.STALE_SECONDS  # else this proves nothing
    assert set(statuses) == {200}  # working through a backlog is not a stall
    assert max(behind) > main.STALE_SECONDS  # but heartbeats must not call the data fresh


def test_listening_socket_is_bound_with_the_stall_timeout():
    with listening_socket("127.0.0.1", 0, stall_seconds=2.5) as sock:
        host, port = sock.getsockname()
        assert host == "127.0.0.1" and port > 0  # 0 lets the OS choose
        assert sock.getsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR)
        if hasattr(socket, "TCP_USER_TIMEOUT"):  # Linux
            assert sock.getsockopt(socket.IPPROTO_TCP, socket.TCP_USER_TIMEOUT) == 2500


def test_loadtest_script_reports_full_delivery(server_url):
    run = subprocess.run(
        [sys.executable, "loadtest.py", "--listeners=20", "--events=2", f"--url={server_url}"],
        cwd=Path(__file__).parent.parent,
        env={**os.environ, "INGEST_TOKEN": TOKEN},
        check=False,
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert run.returncode == 0, run.stderr
    # checked as well because the script exits 0 even when deliveries are missing
    assert "20/20 listeners got every event once, in order" in run.stdout


def test_home_route_reports_readiness(api):
    response = api.get("/")
    assert response.status_code == 200
    assert response.json().keys() == {"ready", "listeners", "tail_age_s"}
