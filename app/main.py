import asyncio
import json
import logging
import os
from contextlib import asynccontextmanager, suppress

import asyncpg
from fastapi import FastAPI, HTTPException, Request
from fastapi.responses import JSONResponse, StreamingResponse
from pydantic import AwareDatetime, BaseModel, Field

from app import db
from app.hub import Hub
from app.state import build_state

DEFAULT_URL = "postgresql://fanatlas:fanatlas@localhost:5433/fanatlas"
PING_SECONDS = 15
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
    async with asyncpg.create_pool(url, init=db.init_connection) as pool:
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
    id: str = Field(min_length=1)
    type: str = Field(min_length=1)
    occurred_at: AwareDatetime  # a naive time would be ambiguous, so it is rejected
    data: dict = Field(default_factory=dict)


@app.post("/matches/{match_id}/events")
async def ingest(match_id: str, event: EventIn, request: Request):
    try:
        status, seq = await db.append(
            request.app.state.pool, match_id, event.id, event.type, event.occurred_at, event.data
        )
    except (asyncpg.DataError, ValueError):
        # Valid JSON that Postgres cannot store (NUL character, NaN, date out of range).
        # It is the sender's mistake, so it must not look like a server failure.
        raise HTTPException(422, "event cannot be stored") from None
    code = {"accepted": 201, "duplicate": 200, "conflict": 409}[status]
    return JSONResponse({"status": status, "seq": seq}, status_code=code)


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
        # Subscribe BEFORE replaying, so nothing committed in between can fall in a gap.
        queue = hub.subscribe(match_id)
        try:
            last = cursor
            for event in await db.match_events(pool, match_id, after=cursor):
                yield sse(event)
                last = event["seq"]
            while True:
                try:
                    event = await asyncio.wait_for(queue.get(), PING_SECONDS)
                except TimeoutError:
                    yield ": ping\n\n"  # keeps proxies from closing an idle stream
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
async def healthz(request: Request):
    await request.app.state.pool.fetchval("SELECT 1")
    return {"ok": True}
