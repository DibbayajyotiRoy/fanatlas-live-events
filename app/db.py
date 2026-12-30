"""All SQL lives here."""

import json
from datetime import datetime
from pathlib import Path

import asyncpg

SCHEMA = Path(__file__).parent.parent / "schema.sql"
APPEND_LOCK = 1  # advisory lock key; any constant will do
COLUMNS = "seq, event_id AS id, type, occurred_at, data, late"


async def init_connection(conn: asyncpg.Connection) -> None:
    await conn.set_type_codec("jsonb", encoder=json.dumps, decoder=json.loads, schema="pg_catalog")


async def apply_schema(pool: asyncpg.Pool) -> None:
    async with pool.acquire() as conn, conn.transaction():
        # locked because CREATE ... IF NOT EXISTS can still collide when processes start together
        await conn.execute("SELECT pg_advisory_xact_lock($1)", APPEND_LOCK)
        # an index build on an existing table may outlast the pool's statement timeout
        await conn.execute("SET LOCAL statement_timeout = 0")
        await conn.execute(SCHEMA.read_text())


async def append(
    pool: asyncpg.Pool, match_id: str, event_id: str, type_: str, occurred_at: datetime, data: dict
) -> tuple[str, int]:
    """Store an event once. Returns (accepted | duplicate | conflict, seq of the stored row)."""
    row = (match_id, event_id, type_, occurred_at, data)
    async with pool.acquire() as conn, conn.transaction():
        # Taken before the insert assigns seq, so seq order equals commit order and a reader
        # using "seq > cursor" can never skip a row that committed late.
        # Known limit: one global lock serialises all appends; move to a per-match cursor if
        # write throughput across many matches ever matters.
        await conn.execute("SELECT pg_advisory_xact_lock($1)", APPEND_LOCK)
        seq = await conn.fetchval(
            """
            INSERT INTO events (match_id, event_id, type, occurred_at, data, late)
            VALUES ($1, $2, $3, $4, $5,
                    COALESCE($4 < (SELECT max(occurred_at) FROM events WHERE match_id = $1), false))
            ON CONFLICT (match_id, event_id) DO NOTHING
            RETURNING seq
            """,
            *row,
        )
        if seq is not None:
            await conn.execute("NOTIFY events")  # delivered only if this transaction commits
            return "accepted", seq

        # Compared by Postgres, not Python: there 1 == True, so a changed value could pass
        # as a duplicate. jsonb equality ignores key order and whitespace.
        stored = await conn.fetchrow(
            "SELECT seq, type = $3 AND occurred_at = $4 AND data = $5 AS same "
            "FROM events WHERE match_id = $1 AND event_id = $2",
            *row,
        )
        if stored["same"]:
            return "duplicate", stored["seq"]
        # first version wins; the disagreeing one is recorded, not applied. Recorded once per
        # payload, so a retrying sender cannot pile up rows; the append lock makes this race-free.
        await conn.execute(
            "INSERT INTO ingest_conflicts (match_id, event_id, type, occurred_at, data) "
            "SELECT $1, $2, $3, $4::timestamptz, $5::jsonb WHERE NOT EXISTS ("
            "SELECT 1 FROM ingest_conflicts WHERE match_id = $1 AND event_id = $2 "
            "AND type = $3 AND occurred_at = $4 AND data = $5)",
            *row,
        )
        return "conflict", stored["seq"]


async def revision(pool: asyncpg.Pool, match_id: str) -> int:
    """seq of the newest event of a match, 0 if it has none."""
    return await pool.fetchval("SELECT COALESCE(max(seq), 0) FROM events WHERE match_id = $1", match_id)


async def match_events(pool: asyncpg.Pool, match_id: str, after: int = 0) -> list[dict]:
    """Events of one match with seq > after, in arrival order."""
    rows = await pool.fetch(
        f"SELECT {COLUMNS} FROM events WHERE match_id = $1 AND seq > $2 ORDER BY seq", match_id, after
    )
    return [dict(row) for row in rows]
