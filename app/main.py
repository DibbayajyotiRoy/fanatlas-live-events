import asyncio
import hmac
import json
import logging
import os
import random
import time
from contextlib import asynccontextmanager, suppress
from typing import Annotated

import asyncpg
from fastapi import APIRouter, FastAPI, HTTPException, Path, Request
from fastapi.responses import JSONResponse, StreamingResponse
from fastapi.routing import APIRoute
from pydantic import AwareDatetime, BaseModel, Field

from app import db
from app.hub import Hub
from app.state import build_state

DEFAULT_URL = "postgresql://fanatlas:fanatlas@localhost:5433/fanatlas"
HEARTBEAT_SECONDS = 15
STALE_SECONDS = 5  # the tailer polls at least once a second
MAX_BODY_BYTES = 64 * 1024
log = logging.getLogger("uvicorn.error")


async def tail(url: str, hub: Hub, cursor: int) -> None:
    """Publish new rows of the log to this process's subscribers, in seq order.

    Reading from the log rather than from the ingest request keeps publish order equal to
    seq order, and works unchanged with several API processes.
    """
    wake = asyncio.Event()
    while True:
        conn = None
        try:
            conn = await asyncpg.connect(url, command_timeout=10)
            await db.init_connection(conn)
            await conn.add_listener("events", lambda *_: wake.set())
            while True:
                wake.clear()  # before the query, so a notify during it is not lost
                rows = await conn.fetch(
                    f"SELECT match_id, {db.COLUMNS} FROM events WHERE seq > $1 ORDER BY seq", cursor
                )
                for row in rows:
                    event = dict(row)
                    hub.publish(event.pop("match_id"), event)
                    cursor = event["seq"]
                hub.synced_at = time.monotonic()
                # the timeout is a poll that covers a missed notification
                with suppress(TimeoutError):
                    await asyncio.wait_for(wake.wait(), 1)
        except Exception:
            log.exception("tailer failed, reconnecting")
            await asyncio.sleep(1)
        finally:
            if conn:
                conn.terminate()


@asynccontextmanager
async def lifespan(app: FastAPI):
    url = os.environ.get("DATABASE_URL", DEFAULT_URL)
    app.state.ingest_token = os.environ.get("INGEST_TOKEN", "")
    if not app.state.ingest_token:
        raise RuntimeError("INGEST_TOKEN must be set to a non-empty value")
    app.state.max_listeners = int(os.environ.get("MAX_LISTENERS", "5000"))
    # A stuck lock or query must fail rather than hang ingest. None of these bounds the wait
    # for a free pool connection.
    async with asyncpg.create_pool(
        url,
        init=db.init_connection,
        command_timeout=10,
        server_settings={
            "lock_timeout": "3s",
            "statement_timeout": "5s",
            "idle_in_transaction_session_timeout": "10s",
        },
    ) as pool:
        await db.apply_schema(pool)
        app.state.pool = pool
        app.state.hub = Hub()
        # read before serving requests: everything after this point gets published
        cursor = await pool.fetchval("SELECT COALESCE(max(seq), 0) FROM events")
        tailer = asyncio.create_task(tail(url, app.state.hub, cursor))
        try:
            yield
        finally:
            tailer.cancel()
            with suppress(asyncio.CancelledError):
                await tailer


app = FastAPI(title="fanatlas", lifespan=lifespan)


class EventIn(BaseModel):
    id: str = Field(min_length=1, max_length=200)
    type: str = Field(min_length=1, max_length=200)
    occurred_at: AwareDatetime  # a naive time would be ambiguous, so it is rejected
    data: dict = Field(default_factory=dict)


class IngestRoute(APIRoute):
    """Checks the token and body size before FastAPI reads the body; a dependency runs after."""

    def get_route_handler(self):
        handler = super().get_route_handler()

        async def guarded(request: Request):
            # bytes: compare_digest raises on non-ASCII str, and headers are decoded as latin-1
            given = request.headers.get("authorization", "").encode("latin-1")
            if not hmac.compare_digest(given, f"Bearer {request.app.state.ingest_token}".encode()):
                raise HTTPException(401, "invalid ingest token")
            length = request.headers.get("content-length")
            # without a declared length (chunked) the size could not be checked up front
            if length is None or "transfer-encoding" in request.headers:
                raise HTTPException(411, "Content-Length required")
            if int(length) > MAX_BODY_BYTES:
                raise HTTPException(413, "body too large")
            return await handler(request)

        return guarded


ingest_router = APIRouter(route_class=IngestRoute)


@ingest_router.post("/matches/{match_id}/events")
async def ingest(match_id: Annotated[str, Path(max_length=200)], event: EventIn, request: Request):
    try:
        status, seq = await db.append(
            request.app.state.pool, match_id, event.id, event.type, event.occurred_at, event.data
        )
    except (asyncpg.DataError, ValueError):
        # Valid JSON that Postgres cannot store (NUL character, NaN, date out of range).
        # It is the sender's mistake, so it must not look like a server failure.
        raise HTTPException(422, "event cannot be stored") from None
    except (asyncpg.LockNotAvailableError, asyncpg.QueryCanceledError, TimeoutError) as error:
        # safe to retry even if the commit did happen: ingest is idempotent
        log.warning("ingest match=%r event=%r timed out: %s", match_id, event.id, type(error).__name__)
        raise HTTPException(503, "database busy, retry", {"Retry-After": "1"}) from None
    level = logging.WARNING if status == "conflict" else logging.INFO
    # %r: both ids are untrusted and must not be able to forge log lines
    log.log(level, "ingest match=%r event=%r status=%s seq=%s", match_id, event.id, status, seq)
    code = {"accepted": 201, "duplicate": 200, "conflict": 409}[status]
    return JSONResponse({"status": status, "seq": seq}, status_code=code)


app.include_router(ingest_router)


@app.get("/matches/{match_id}/state")
async def state(match_id: str, request: Request):
    return build_state(match_id, await db.match_events(request.app.state.pool, match_id))


def sse(event: dict) -> str:
    body = json.dumps(event, default=lambda value: value.isoformat())  # only datetimes need it
    return f"id: {event['seq']}\nevent: match_event\ndata: {body}\n\n"


@app.get("/matches/{match_id}/stream")
async def stream(match_id: str, request: Request):
    # The browser sends the header on reconnect; the query parameter is for manual resume.
    raw = request.headers.get("last-event-id", request.query_params.get("last_event_id", "0"))
    try:
        cursor = int(raw)
        if abs(cursor) >= 2**63:  # would not fit BIGINT and fail mid-stream
            raise ValueError
    except ValueError:
        raise HTTPException(400, "last event id must be an integer") from None
    pool, hub = request.app.state.pool, request.app.state.hub

    async def events():
        # Not a 503: per the WHATWG spec a non-200 response stops EventSource reconnecting for good.
        # No await between this check and subscribe, so the cap is exact (per process).
        if hub.count() >= request.app.state.max_listeners:
            yield "retry: 30000\n\n"
            return
        # Subscribe BEFORE replaying, so nothing committed in between can fall in a gap.
        queue = hub.subscribe(match_id)
        try:
            # jitter, so listeners do not all reconnect in the same instant after a restart
            yield f"retry: {random.randint(1000, 5000)}\n\n"
            last = cursor
            for event in await db.match_events(pool, match_id, after=cursor):
                yield sse(event)
                last = event["seq"]
            while True:
                try:
                    event = await asyncio.wait_for(queue.get(), HEARTBEAT_SECONDS)
                except TimeoutError:
                    # A real event, not a comment EventSource cannot see, so a listener can tell a
                    # quiet match from stale data. No id: line, so the resume cursor is untouched.
                    age = round(time.monotonic() - hub.synced_at, 2)
                    yield f'event: heartbeat\ndata: {{"synced_age_s": {age}}}\n\n'
                    continue
                if event is None:  # the hub dropped us for being too slow
                    return
                if event["seq"] > last:  # skip the overlap between replay and live
                    yield sse(event)
                    last = event["seq"]
        finally:
            hub.unsubscribe(match_id, queue)

    headers = {"Cache-Control": "no-cache", "X-Accel-Buffering": "no"}
    return StreamingResponse(events(), media_type="text/event-stream", headers=headers)


@app.get("/healthz")
async def healthz():
    return {"ok": True}  # liveness only: a database outage must not get the process restarted


@app.get("/readyz")
async def readyz(request: Request):
    hub = request.app.state.hub
    try:
        async with asyncio.timeout(3):  # also covers waiting for a pool connection
            await request.app.state.pool.fetchval("SELECT 1")
        database_ok = True
    except Exception:
        log.exception("readiness check failed")
        database_ok = False
    age = time.monotonic() - hub.synced_at
    ready = database_ok and age <= STALE_SECONDS
    body = {"ready": ready, "listeners": hub.count(), "tail_age_s": round(age, 2)}
    return JSONResponse(body, status_code=200 if ready else 503)
