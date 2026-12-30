"""What ingest refuses, and how: bad tokens, oversized input, a stuck database."""

import asyncio
import http.client
import json
import time

import asyncpg
import httpx
import pytest
from conftest import DATABASE_URL, TOKEN
from fastapi import FastAPI
from test_api import KICKOFF, get_state, ingest, listen

from app.db import APPEND_LOCK
from app.main import MAX_BODY_BYTES, lifespan


@pytest.mark.parametrize(
    "headers",
    [{}, {"Authorization": "Bearer wrong"}, {"Authorization": "Bearer tökén".encode()}],
    ids=["missing", "wrong", "non-ascii"],
)
def test_ingest_without_the_right_token_is_401_and_stores_nothing(api, server_url, match, headers):
    # httpx.post, not the api fixture, which sends the right token by default
    response = httpx.post(f"{server_url}{match}/events", json=KICKOFF, headers=headers)
    assert response.status_code == 401
    assert get_state(api, match)["events"] == []

    assert ingest(api, match, [KICKOFF])[0].status_code == 201  # same event, right token


def test_state_and_stream_are_public(api, server_url, match):
    ingest(api, match, [KICKOFF])
    with httpx.Client(base_url=server_url, timeout=5) as anonymous:
        assert len(get_state(anonymous, match)["events"]) == 1
        with listen(anonymous, match) as events:
            assert next(events)["id"] == KICKOFF["id"]


@pytest.mark.parametrize("token", [None, ""])
def test_app_refuses_to_start_without_a_token(monkeypatch, token):
    if token is None:
        monkeypatch.delenv("INGEST_TOKEN")
    else:
        monkeypatch.setenv("INGEST_TOKEN", token)

    async def start():
        async with lifespan(FastAPI()):
            pass

    with pytest.raises(RuntimeError, match="INGEST_TOKEN"):
        asyncio.run(start())


def test_body_limit_is_exactly_64_kib(api, match):
    def post(size):
        body = json.dumps(KICKOFF).ljust(size)  # trailing spaces are valid JSON
        return api.post(f"{match}/events", content=body, headers={"Content-Type": "application/json"})

    assert MAX_BODY_BYTES == 64 * 1024
    assert post(MAX_BODY_BYTES + 1).status_code == 413
    assert get_state(api, match)["events"] == []
    assert post(MAX_BODY_BYTES).status_code == 201


@pytest.mark.parametrize("token, status", [("wrong", 401), (TOKEN, 413)])
def test_oversized_request_is_refused_before_its_body_is_read_token_first(server_url, match, token, status):
    connection = http.client.HTTPConnection(server_url.removeprefix("http://"), timeout=5)
    try:
        connection.putrequest("POST", f"{match}/events")
        connection.putheader("Authorization", f"Bearer {token}")
        connection.putheader("Content-Length", str(10**9))
        connection.endheaders()  # the body is never sent, so a server waiting for it would time out
        assert connection.getresponse().status == status
    finally:
        connection.close()


def test_chunked_body_without_a_declared_length_is_411(api, match):
    chunks = iter([json.dumps(KICKOFF).encode()])  # httpx sends an iterator chunked
    assert api.post(f"{match}/events", content=chunks).status_code == 411
    assert get_state(api, match)["events"] == []


def test_ids_and_type_may_be_200_characters_but_not_201(api, match):
    longest = match.ljust(len("/matches/") + 200, "m")
    event = {**KICKOFF, "id": "i" * 200, "type": "t" * 200}

    assert ingest(api, f"{longest}m", [event])[0].status_code == 422
    too_long = [{**event, "id": "i" * 201}, {**event, "type": "t" * 201}]
    assert [r.status_code for r in ingest(api, longest, too_long)] == [422, 422]
    assert ingest(api, longest, [event])[0].status_code == 201


def test_stuck_append_lock_gives_a_503_that_is_safe_to_retry(api, match):
    """SLOW: about 3 s, the real lock timeout. Blocks every ingest in this database meanwhile."""

    async def ingest_while_locked():
        conn = await asyncpg.connect(DATABASE_URL, timeout=3)
        try:
            await conn.execute("SELECT pg_advisory_lock($1)", APPEND_LOCK, timeout=5)
            started = time.monotonic()
            [response] = await asyncio.to_thread(ingest, api, match, [KICKOFF])
            return response, time.monotonic() - started
        finally:
            conn.terminate()  # ending the session releases the lock, whatever happened above

    response, elapsed = asyncio.run(ingest_while_locked())
    assert response.status_code == 503
    assert int(response.headers["Retry-After"]) >= 1
    assert 2.5 < elapsed < 4.5
    assert get_state(api, match)["events"] == []

    assert ingest(api, match, [KICKOFF])[0].status_code == 201
