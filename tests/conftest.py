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

from app.main import DEFAULT_URL, app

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

    # port 0: the OS picks a free one. The shutdown timeout ends any stream still open.
    server = uvicorn.Server(uvicorn.Config(app, port=0, log_level="warning", timeout_graceful_shutdown=1))
    thread = threading.Thread(target=server.run, daemon=True)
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
    # The timeout also bounds every stream read, so no test can hang.
    headers = {"Authorization": f"Bearer {TOKEN}"}
    with httpx.Client(base_url=server_url, timeout=5, headers=headers) as client:
        yield client


@pytest.fixture
def match():
    return f"/matches/test-{uuid4()}"
