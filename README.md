# fanatlas

A small backend that ingests a live football match event feed from an imperfect provider, stores it in PostgreSQL as an append-only log, and streams it to connected clients over Server-Sent Events. The match state (score, timeline, cancelled goals) is derived from the log on request.

## Run

Everything in containers (API on port 8000, Postgres on host port 5433):

```sh
docker compose up --build
```

Then, from another terminal:

```sh
curl -N http://localhost:8000/matches/demo/stream    # leave open to watch events arrive
uv run python -m app.replay feed.txt                 # posts feed.txt in file order, prints the state
curl http://localhost:8000/matches/demo/state
curl -N 'http://localhost:8000/matches/demo/stream?last_event_id=3'   # resume after a cursor
```

Replay options: `--match demo --date 2027-01-04 --url http://localhost:8000`. Replaying into the same match again reports every line as `duplicate`; use another `--match` for a fresh run.

API on the host, only the database in compose:

```sh
docker compose up -d db
uv run uvicorn app.main:app --timeout-graceful-shutdown 3
```

The timeout is there because SSE streams never end by themselves, so shutdown would otherwise wait for them.

Tests (need the `db` service up):

```sh
docker compose up -d db
uv run pytest
```

## API

| Request | Result |
|---|---|
| `POST /matches/{match_id}/events` `{id, type, occurred_at, data}` | 201 `accepted`, 200 `duplicate`, 409 `conflict`, each with `seq`; 422 if invalid or `occurred_at` has no timezone |
| `GET /matches/{match_id}/state` | score, timeline in match order, warnings, `revision` (highest `seq`) |
| `GET /matches/{match_id}/stream` | SSE in arrival order; resume with `Last-Event-ID` or `?last_event_id=` |
| `GET /healthz` | `{"ok": true}` |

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
| Same id, different payload | First version is kept; the new one goes to `ingest_conflicts`; 409 | `app/db.py` `append` |
| Valid JSON that Postgres cannot store (NUL character, `NaN`, date out of range) | 422, nothing stored | `app/main.py` `ingest` |
| Slow listener | Its queue (256) fills, it is dropped and its stream ends; other listeners are not delayed | `app/hub.py` |
| Reconnecting listener | Subscribes first, replays `seq > cursor` from Postgres, then continues live, skipping the overlap | `app/main.py` `stream` |
| Ingest to listeners | A background task reads new rows from the log (woken by `NOTIFY`, polling every second as a fallback) and publishes them in `seq` order | `app/main.py` `tail` |

## Assumptions

- The feed has no date or timezone: times are taken as UTC on the date given by `--date`.
- `team` on a goal is the side credited with it.
- The provider's `score` field is stored but not used; the score is derived from the events.
- The match id is chosen by the caller.

## Known limits

- All appends are serialised by one advisory lock, which keeps `seq` order equal to commit order. If write throughput across many matches matters, move to a per-match cursor.
- No authentication on ingest or streaming.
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
