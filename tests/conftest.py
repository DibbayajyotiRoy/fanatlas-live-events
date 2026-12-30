"""A real server on a real PostgreSQL; each test uses its own match, so nothing needs cleaning up."""

import asyncio
import os
import threading
import time
from uuid import uuid4

import asyncpg
import httpx
import pytest
import uvicorn

from app import main
from app.main import DEFAULT_URL, app
from app.serve import listening_socket

TOKEN = os.environ["INGEST_TOKEN"] = "test-token"  # read at app startup
DATABASE_URL = os.environ.get("DATABASE_URL", DEFAULT_URL)


async def fetch(query: str, *args) -> list[asyncpg.Record]:
    conn = await asyncpg.connect(DATABASE_URL, timeout=3)
    try:
        return await conn.fetch(query, *args)
    finally:
        await conn.close()


def eventually(condition, timeout=5) -> bool:
    """Poll for something the server does asynchronously; False if it never happens."""
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if condition():
            return True
        time.sleep(0.02)
    return False


@pytest.fixture(scope="session")
def server():
    try:
        asyncio.run(fetch("SELECT 1"))
    except (OSError, TimeoutError) as error:
        if os.environ.get("CI"):
            raise  # skipping here would let a misconfigured pipeline pass
        pytest.skip(f"PostgreSQL unreachable, run `docker compose up -d --wait db` ({error})")

    # Set before startup: the heartbeat task reads it each time it goes to sleep.
    main.HEARTBEAT_SECONDS = 0.2
    # port 0: the OS picks a free one. A stall timeout of 1 s instead of 30 so it can be tested.
    sock = listening_socket("127.0.0.1", 0, stall_seconds=1)
    # the shutdown timeout ends any stream still open
    server = uvicorn.Server(uvicorn.Config(app, log_level="warning", timeout_graceful_shutdown=1))
    thread = threading.Thread(target=server.run, kwargs={"sockets": [sock]}, daemon=True)
    thread.start()
    try:
        deadline = time.monotonic() + 10
        while not server.started:
            assert thread.is_alive() and time.monotonic() < deadline, "server did not start"
            time.sleep(0.02)
        yield server
    finally:
        server.should_exit = True
        thread.join(timeout=5)


@pytest.fixture(scope="session")
def server_url(server):
    url = f"http://127.0.0.1:{server.servers[0].sockets[0].getsockname()[1]}"
    httpx.get(f"{url}/healthz").raise_for_status()
    return url


@pytest.fixture
def api(server_url):
    # The timeout bounds each read. Heartbeats keep resetting it on a stream, so listen() in
    # test_api.py adds an overall deadline.
    headers = {"Authorization": f"Bearer {TOKEN}"}
    with httpx.Client(base_url=server_url, timeout=5, headers=headers) as client:
        yield client


@pytest.fixture
def match():
    return f"/matches/test-{uuid4()}"
