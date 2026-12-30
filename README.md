# fanatlas

A small backend that ingests a live football match event feed from an imperfect provider, stores it in PostgreSQL as an append-only log, and streams it to connected clients over Server-Sent Events. The match state (score, timeline, cancelled goals) is derived from the log.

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
INGEST_TOKEN=dev-only-token uv run python -m app.serve
```

The app refuses to start without `INGEST_TOKEN`. Other settings:

| Variable | Default | |
|---|---|---|
| `DATABASE_URL` | the compose database | |
| `MAX_LISTENERS` | 5000 | per process |
| `HOST`, `PORT` | `127.0.0.1`, `8000` | IPv4; the container image sets `HOST=0.0.0.0` |
| `LISTENER_STALL_SECONDS` | 30 | a connection whose sent data makes no progress for this long is reset (Linux) |

Use the launcher (`app/serve.py`) rather than the `uvicorn` command: it sets that stall timeout on the listening socket, and bounds shutdown to 3 s because SSE streams never end by themselves.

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
| `GET /readyz`, `GET /` | readiness: `{ready, listeners, tail_age_s}`; 503 if the database does not answer or the log reader has made no progress for 5 s |

Besides `match_event`, a stream carries:

- `retry:` first, a random 1000 to 5000 ms, so listeners do not all reconnect at once after a restart.
- `event: heartbeat` with `{"synced_age_s": n}` every 15 s, sent by its own task so it continues when the log reader stalls. It has no `id`, so the resume cursor does not move. The value is the time since the log reader last reached the end of the log, so it grows both when the reader has stalled and while it works through a backlog. A growing value means the data is delayed, not that the match is quiet.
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
| Slow listener | Its queue (256) fills, it is dropped from the hub and its stream ends; other listeners are not delayed. A heartbeat that does not fit is skipped, not a reason to drop | `app/hub.py` |
| Listener that stops reading | `send()` blocks, so the stream cannot end itself. The kernel resets the connection after `LISTENER_STALL_SECONDS` without progress (`TCP_USER_TIMEOUT`, Linux only; elsewhere use a reverse proxy's send timeout) | `app/serve.py` |
| Reconnecting listener | Subscribes first, replays `seq > cursor` from Postgres, then continues live, skipping the overlap | `app/main.py` `stream` |
| Ingest to listeners | A background task reads new rows from the log (woken by `NOTIFY`, polling every second as a fallback), encodes each once and publishes them in `seq` order, yielding after each so listeners keep up with a large batch | `app/main.py` `tail` |
| Repeated state requests | The encoded state is cached per match with the `revision` it was built at and rebuilt only when the match's newest `seq` differs | `app/main.py` `state` |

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
- State is rebuilt from the whole match after each new event of that match. The cache is per process and keeps one entry per match that has events and has been asked for; it is never evicted.
- One task publishes all matches in `seq` order, so a large batch in one match delays events of every other match until it is through (600 events to 5,000 listeners: 40 to 50 s).
- A client that reads only a few KB/s can look stalled to the kernel and be reset: with the 30 s default, over loopback, 10 KB/s survived and 2 KB/s did not. It reconnects and resumes.
- A listener that is still running its replay query when more than 256 new events arrive overflows its queue and is dropped. It resumes from its cursor.
- Several state requests arriving together right after an event each rebuild the state; they are not combined.
- An authenticated sender that declares a body and never sends it holds its connection: there is no read timeout.
- A listener whose cursor is ahead of the log (after a database reset) receives nothing until `seq` passes it.
- An id containing a lone UTF-16 surrogate gets a 500 from the framework's validation error handler. Nothing is stored.

## Measured

i7-12650H (10 cores, 16 threads), 15 GiB RAM, Linux 7.3, PostgreSQL 16 in Docker with `fsync` on. Load clients and server shared the machine and talked over loopback: no TLS, no real network, access log on. It is a desktop with other programs running, so read the figures as approximate. They are not a capacity figure for real networks.

Fan-out, one process, 20 events posted 1 s apart. Latency is from the start of the POST to each listener receiving the event, over all listeners and events. "Before" is the previous commit under the same conditions; each cell shows two runs.

| Listeners | | median ms | p99 ms | max ms | server memory |
|---|---|---|---|---|---|
| 1,000 | before | 30, 28 | 51, 53 | 53, 57 | 90 MB |
| 1,000 | after | 28, 23 | 39, 43 | 40, 45 | 89 MB |
| 5,000 | before | 90, 87 | 321, 313 | 344, 336 | 227 MB |
| 5,000 | after | 60, 61 | 270, 292 | 280, 305 | 219 MB |
| 10,000 | before | 187, 188 | 688, 705 | 725, 745 | 395 MB |
| 10,000 | after | 127, 119 | 609, 519 | 635, 538 | 380 MB |
| 50,000 (10 events, one run) | after | 630 | 2,734 | 2,793 | 1.7 GB |

Every listener received every event once and in order. Connecting took 0.4 s (1,000), 2 s (5,000), 4.5 s (10,000) and 27 s (50,000). The high p99 is a minority of events arriving late as a whole: CPython's full garbage collections, timed at 250 to 410 ms at 10,000 listeners. Collector tuning was not done. A later run with the machine busier gave a median of 157 to 164 ms at 10,000.

Other cases, one process unless stated:

| Case | Result |
|---|---|
| 600 events committed at once, 5,000 listeners | before: all 5,000 dropped. After: none dropped, every listener had all 600 after 41 to 53 s |
| 5,000 listeners connecting at once to a match with 200 events | all had the full replay after 12 to 13 s (median 6 s); about the same before and after |
| Two processes, 1,000 listeners on one, ingest to the other | median 25 ms, p99 39 to 43 ms; ingest to the same process: median 24 to 27 ms, p99 41 to 42 ms |
| Ingest, 1 poster | about 175 events/s, p99 10 ms |
| Ingest, 50 concurrent posters | 210 to 220 events/s, p99 275 ms |
| `GET /state`, 5,000-event match (699 KB), 1 client | 15 requests/s before, 817 with the cache |
| the same, 10 clients | 16 requests/s before, 3,094 with the cache |

To repeat the fan-out runs:

```sh
ulimit -n 100000                                        # in both terminals
INGEST_TOKEN=t MAX_LISTENERS=100000 uv run python -m app.serve
uv run python loadtest.py --listeners 10000 --events 20 --token t
```

It leaves its events under match ids starting with `load-`.

## Scaling path

1. **One process** is comfortable to about 5,000 listeners (median 60 ms, worst 0.3 s). 10,000 works with a worst case near 0.6 s; 50,000 delivers everything but takes up to 2.8 s.
2. **More API processes** behind a load balancer need no code change, because each one reads the log itself; a second process added no measurable latency. Each holds 10 pool connections and 1 for the log reader, so Postgres's default limit of 100 connections allows about 8 processes before a pooler or a higher limit is needed.
3. **Reconnect storms** are the next bottleneck: every reconnecting listener runs and encodes its own replay (12 to 13 s for 5,000 listeners and 200 events). A replay cache shared per match would fix it; it is not built. The random `retry:` delay only spreads the start over a few seconds.
4. **Ingest** is capped by the single append lock at about 200 events/s across all matches. A per-match lock is not a drop-in fix: two matches' rows can then commit out of `seq` order, and the log reader's single `seq > cursor` read skips the late one. It needs a cursor per match.
5. **Many matches or very large audiences:** separate ingest from fan-out processes, and assign matches to fan-out nodes so each node reads and holds only its own.
