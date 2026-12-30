# fanatlas

A small backend that ingests a live football match event feed from an imperfect provider, stores it in PostgreSQL as an append-only log, and streams it to connected clients over Server-Sent Events. The match state (score, timeline, cancelled goals) is derived from the log on request.

## Run

Everything in containers (API on port 8000, Postgres on host port 5433):

```sh
docker compose up --build
```

Ingest needs a bearer token. Compose uses `dev-only-token` unless `INGEST_TOKEN` is set in your shell; that default is public, so set your own anywhere others can reach port 8000.

Then, from another terminal:

```sh
curl -N http://localhost:8000/matches/demo/stream    # leave open to watch events arrive
export INGEST_TOKEN=dev-only-token                   # must match the server's
uv run python -m app.replay feed.txt                 # posts feed.txt in file order, prints the state
curl -H "Authorization: Bearer $INGEST_TOKEN" -H 'Content-Type: application/json' \
  -d '{"id": "e200", "type": "corner", "occurred_at": "2027-01-04T14:30:00Z"}' \
  http://localhost:8000/matches/demo/events
curl http://localhost:8000/matches/demo/state
curl -N 'http://localhost:8000/matches/demo/stream?last_event_id=3'   # resume after a cursor
```

Replay options: `--match demo --date 2027-01-04 --url http://localhost:8000 --token <token>` (token defaults to `INGEST_TOKEN`). Replaying into the same match again reports every line as `duplicate`; use another `--match` for a fresh run.

API on the host, only the database in compose:

```sh
docker compose up -d db
INGEST_TOKEN=dev-only-token uv run uvicorn app.main:app --timeout-graceful-shutdown 3
```

The app refuses to start without `INGEST_TOKEN`. Other settings: `DATABASE_URL` (default: the compose database) and `MAX_LISTENERS` (default 5000, per process).

The timeout is there because SSE streams never end by themselves, so shutdown would otherwise wait for them.

Tests (need the `db` service up):

```sh
docker compose up -d db
uv run pytest
uv run ruff check && uv run ruff format --check
```

CI (`.github/workflows/ci.yml`) runs the same three commands against Postgres 16; there an unreachable database fails the run instead of skipping.

## API

| Request | Result |
|---|---|
| `POST /matches/{match_id}/events` `{id, type, occurred_at, data}` | Needs `Authorization: Bearer <INGEST_TOKEN>`. 201 `accepted`, 200 `duplicate`, 409 `conflict`, each with `seq`. 401 bad token; 411 no `Content-Length`; 413 body over 64 KiB; 422 invalid, `id`, `type` or `match_id` over 200 characters, or `occurred_at` without a timezone; 503 with `Retry-After` when the database times out (safe to resend) |
| `GET /matches/{match_id}/state` | score, timeline in match order, warnings, `revision` (highest `seq`) |
| `GET /matches/{match_id}/stream` | SSE in arrival order; resume with `Last-Event-ID` or `?last_event_id=` |
| `GET /healthz` | liveness: `{"ok": true}`, does not touch the database |
| `GET /readyz` | readiness: `{ready, listeners, tail_age_s}`; 503 if the database does not answer or the log has not been read for 5 s |

Besides `match_event`, a stream carries:

- `retry:` first, a random 1000 to 5000 ms, so listeners do not all reconnect at once after a restart.
- `event: heartbeat` with `{"synced_age_s": n}` after 15 s without an event. It has no `id`, so the resume cursor does not move. A growing value means the data is delayed, not that the match is quiet.
- Only `retry: 30000`, then close, when the process is at `MAX_LISTENERS`. The status is 200 on purpose: `EventSource` stops reconnecting for good on any other status.

## Expected final state for the supplied feed

Observed on an empty database:

```
e101 accepted seq=1
e102 accepted seq=2
e102 duplicate seq=2
e104 accepted seq=4
e103 accepted seq=5
e105 accepted seq=6
```

State (same content as the replay output, one event per line):

```json
{"match_id": "demo", "revision": 6, "score": {"home": 0, "away": 0},
 "events": [
  {"seq": 1, "id": "e101", "type": "kickoff",        "occurred_at": "2027-01-04T14:02:10+00:00", "data": {}, "late": false},
  {"seq": 2, "id": "e102", "type": "goal",           "occurred_at": "2027-01-04T14:21:44+00:00", "data": {"team": "home", "score": "1-0", "player": "A"}, "late": false, "cancelled_by": "e105"},
  {"seq": 5, "id": "e103", "type": "substitution",   "occurred_at": "2027-01-04T14:22:50+00:00", "data": {}, "late": true},
  {"seq": 4, "id": "e104", "type": "yellow_card",    "occurred_at": "2027-01-04T14:23:05+00:00", "data": {"team": "away", "player": "B"}, "late": false},
  {"seq": 6, "id": "e105", "type": "goal_cancelled", "occurred_at": "2027-01-04T14:24:30+00:00", "data": {"ref": "e102", "reason": "VAR"}, "late": false}
 ],
 "warnings": []}
```

`seq` 3 is missing because the rejected duplicate still consumed a sequence value. `seq` is increasing, not contiguous.

## How it handles the feed

| Case | What happens | Where |
|---|---|---|
| Duplicate delivery | `UNIQUE (match_id, event_id)` with `ON CONFLICT DO NOTHING`; reported as `duplicate`, nothing new stored or streamed | `app/db.py` `append` |
| Out-of-order arrival | Stored with a new `seq` (arrival order) and `late: true`; state sorts by `(occurred_at, seq)` (match order). A resuming client still receives it because its `seq` is higher than the cursor | `app/db.py`, `app/state.py` |
| Cancellation | `goal_cancelled` is just another event; the goal stays in the timeline with `cancelled_by` and is not counted, whichever of the two arrives first | `app/state.py` |
| Same id, different payload | First version is kept; the new one goes to `ingest_conflicts`, once per distinct payload; 409 | `app/db.py` `append` |
| Valid JSON that Postgres cannot store (NUL character, `NaN`, date out of range) | 422, nothing stored | `app/main.py` `ingest` |
| Stuck lock or slow query | Database timeouts (lock 3 s, statement 5 s) turn it into a 503 the sender can retry | `app/main.py` |
| Process loses the log (database down, tailer stalled) | `/readyz` turns 503 and heartbeats show a growing `synced_age_s`; both recover on reconnect | `app/main.py` |
| Too many listeners | Refused with `retry: 30000` and a clean close | `app/main.py` `stream` |
| Slow listener | Its queue (256) fills, it is dropped and its stream ends; other listeners are not delayed | `app/hub.py` |
| Reconnecting listener | Subscribes first, replays `seq > cursor` from Postgres, then continues live, skipping the overlap | `app/main.py` `stream` |
| Ingest to listeners | A background task reads new rows from the log (woken by `NOTIFY`, polling every second as a fallback) and publishes them in `seq` order | `app/main.py` `tail` |

## Assumptions

- The feed has no date or timezone: times are taken as UTC on the date given by `--date`.
- `team` on a goal is the side credited with it.
- The provider's `score` field is stored but not used; the score is derived from the events.
- The match id is chosen by the caller.
- There is one provider, so one shared ingest token is enough; TLS is terminated in front of the app.
- Match data is public, so reading state and streaming need no token.

## Known limits

- All appends are serialised by one advisory lock, which keeps `seq` order equal to commit order. If write throughput across many matches matters, move to a per-match cursor.
- No authentication on streaming or state. Ingest uses a single static token: no rotation or rate limiting.
- The database timeouts do not bound waiting for a free pool connection.
- The body limit relies on `Content-Length`, so chunked uploads are refused.
- `MAX_LISTENERS` counts subscribers per process. A dropped slow listener no longer counts, even while its socket is still closing.
- The subscriber hub is in memory, one per process; Postgres is the shared source, so several API processes work.
- The provider sends no sequence number, so a dropped event cannot be detected.
- State is rebuilt from the whole match on every request, which is fine for one match's worth of events.
- More than 256 events for one match published in a single pass (for example after a database outage) disconnects that match's listeners. They reconnect and replay, so nothing is lost.
- A listener whose cursor is ahead of the log (after a database reset) receives nothing until `seq` passes it.
- An id containing a lone UTF-16 surrogate gets a 500 from the framework's validation error handler. Nothing is stored.

## Measured

One API process, listeners on the same machine over loopback, supplied feed replayed once all were connected. Every listener received all five events in arrival order.

| Listeners | Last event received after its POST was sent |
|---|---|
| 1,000 | median 35 ms, max 45 ms |
| 3,000 | median 108 ms, max 148 ms |

Server memory after both runs was about 160 MB. This shows headroom at the brief's 1,000 listeners; it is not a capacity figure for real networks or a busier feed.
