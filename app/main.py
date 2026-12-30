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
from fastapi.encoders import jsonable_encoder
from fastapi.responses import JSONResponse, Response, StreamingResponse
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


def sse(event: dict) -> str:
    body = json.dumps(event, default=lambda value: value.isoformat())  # only datetimes need it
    return f"id: {event['seq']}\nevent: match_event\ndata: {body}\n\n"


async def heartbeat(hub: Hub) -> None:
    """Tell every listener how old the data is. Its own task, so it keeps going when the tailer stalls."""
    while True:
        await asyncio.sleep(HEARTBEAT_SECONDS)
        age = round(time.monotonic() - hub.synced_at, 2)
        # A real event, not a comment EventSource cannot see, so a listener can tell a quiet match
        # from stale data. No id: line and no seq, so no resume cursor moves.
        hub.broadcast((None, f'event: heartbeat\ndata: {{"synced_age_s": {age}}}\n\n'))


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
                    match_id = event.pop("match_id")
                    # serialised here, once, instead of once per listener
                    hub.publish(match_id, (event["seq"], sse(event)))
                    cursor = event["seq"]
                    # a large batch can take longer than STALE_SECONDS: that is progress, not a stall
                    # (synced_at is not touched: listeners of other matches are still waiting)
                    hub.progress_at = time.monotonic()
                    # let listeners drain: otherwise a burst larger than a queue would drop
                    # every listener of the match, fast ones included
                    await asyncio.sleep(0)
                hub.synced_at = hub.progress_at = time.monotonic()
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
        app.state.states = {}  # match id -> (revision, JSON body), see the state route
        # read before serving requests: everything after this point gets published
        cursor = await pool.fetchval("SELECT COALESCE(max(seq), 0) FROM events")
        tasks = [
            asyncio.create_task(tail(url, app.state.hub, cursor)),
            asyncio.create_task(heartbeat(app.state.hub)),
        ]
        try:
            yield
        finally:
            for task in tasks:
                task.cancel()
            await asyncio.gather(*tasks, return_exceptions=True)


app = FastAPI(title="fanatlas", lifespan=lifespan)


# NUL is the one character Postgres text cannot hold; without this a GET would fail as a 500
MatchId = Annotated[str, Path(max_length=200, pattern=r"^[^\x00]+$")]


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
async def ingest(match_id: MatchId, event: EventIn, request: Request):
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
async def state(match_id: MatchId, request: Request):
    pool, states = request.app.state.pool, request.app.state.states
    revision = await db.revision(pool, match_id)
    cached = states.get(match_id)
    if cached and cached[0] == revision:
        body = cached[1]
    else:
        built = build_state(match_id, await db.match_events(pool, match_id))
        # the encoded bytes: nothing can mutate them, and a hit skips the encoding as well
        body = JSONResponse(jsonable_encoder(built)).body
        # Per process. Bounded by one entry per match that has events and has been asked for:
        # an unknown id is not stored, so anonymous requests cannot grow it.
        if built["revision"]:
            states[match_id] = (built["revision"], body)
    return Response(body, media_type="application/json")


@app.get("/matches/{match_id}/stream")
async def stream(match_id: MatchId, request: Request):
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
            # None: the hub dropped us for being too slow
            while (item := await queue.get()) is not None:
                seq, text = item
                if seq is None:  # heartbeat
                    yield text
                elif seq > last:  # skip the overlap between replay and live
                    yield text
                    last = seq
        finally:
            hub.unsubscribe(match_id, queue)

    headers = {"Cache-Control": "no-cache", "X-Accel-Buffering": "no"}
    return StreamingResponse(events(), media_type="text/event-stream", headers=headers)


@app.get("/healthz")
async def healthz():
    return {"ok": True}  # liveness only: a database outage must not get the process restarted


@app.get("/")  # so opening the service in a browser shows its status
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
    age = time.monotonic() - hub.progress_at
    ready = database_ok and age <= STALE_SECONDS
    body = {"ready": ready, "listeners": hub.count(), "tail_age_s": round(age, 2)}
    return JSONResponse(body, status_code=200 if ready else 503)
