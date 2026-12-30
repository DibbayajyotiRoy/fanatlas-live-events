"""Ingest, state and streaming over HTTP, end to end."""

import asyncio
import json
import time
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from datetime import date
from itertools import islice
from pathlib import Path

import pytest
from conftest import fetch

from app import main
from app.feed import parse_line
from app.state import build_state

FEED_FILE = Path(__file__).parent.parent / "feed.txt"
FEED = [parse_line(line, date(2027, 1, 4)) for line in FEED_FILE.read_text().splitlines()]
KICKOFF, GOAL = FEED[0], FEED[1]


def ingest(api, match, events):
    return [api.post(f"{match}/events", json=event) for event in events]


def get_state(api, match):
    return api.get(f"{match}/state").raise_for_status().json()


@contextmanager
def listen(api, match, **request):
    """Open the stream and give an iterator over its events."""

    def events(response):
        for line in response.iter_lines():
            # heartbeats keep resetting the client's read timeout, so bound the whole stream
            assert time.monotonic() < deadline, "stream did not deliver in time"
            if line.startswith("event: "):
                name = line.removeprefix("event: ")
            elif line.startswith("id: "):
                cursor = int(line.removeprefix("id: "))
            elif line.startswith("data: ") and name == "match_event":
                event = json.loads(line.removeprefix("data: "))
                assert event["seq"] == cursor  # the SSE id is what a client resumes from
                yield event

    deadline = time.monotonic() + 10
    with api.stream("GET", f"{match}/stream", **request) as response:
        response.raise_for_status()
        yield events(response)


def test_supplied_feed_gives_the_required_end_state(api, match):
    responses = ingest(api, match, FEED)
    assert [(r.status_code, r.json()["status"]) for r in responses] == [
        (201, "accepted"),
        (201, "accepted"),
        (200, "duplicate"),
        (201, "accepted"),
        (201, "accepted"),
        (201, "accepted"),
    ]

    state = get_state(api, match)
    assert state["score"] == {"home": 0, "away": 0}
    assert [(e["id"], e["late"], e.get("cancelled_by")) for e in state["events"]] == [
        ("e101", False, None),
        ("e102", False, "e105"),
        ("e103", True, None),
        ("e104", False, None),
        ("e105", False, None),
    ]


def test_same_id_with_different_content_is_a_recorded_conflict(api, match):
    ingest(api, match, [GOAL])
    before = get_state(api, match)

    [response] = ingest(api, match, [{**GOAL, "data": {"team": "away"}}])
    assert (response.status_code, response.json()["status"]) == (409, "conflict")
    assert get_state(api, match) == before

    rows = asyncio.run(
        fetch("SELECT event_id, data FROM ingest_conflicts WHERE match_id = $1", match.split("/")[-1])
    )
    assert [(row["event_id"], json.loads(row["data"])) for row in rows] == [("e102", {"team": "away"})]


def test_each_distinct_conflict_is_recorded_once_however_often_it_is_resent(api, match):
    def recorded():
        query = "SELECT data FROM ingest_conflicts WHERE match_id = $1 ORDER BY id"
        return [json.loads(row["data"]) for row in asyncio.run(fetch(query, match.split("/")[-1]))]

    ingest(api, match, [GOAL])
    resent = ingest(api, match, [{**GOAL, "data": {"team": "away"}}] * 3)
    assert [r.status_code for r in resent] == [409, 409, 409]
    assert recorded() == [{"team": "away"}]

    ingest(api, match, [{**GOAL, "data": {"team": "nobody"}}])
    assert recorded() == [{"team": "away"}, {"team": "nobody"}]


def test_conflict_is_a_warning_and_a_newline_in_an_id_cannot_forge_a_log_line(api, match, caplog):
    forged = {**GOAL, "id": "e1\nINFO: all good"}
    ingest(api, match, [forged, {**forged, "type": "corner"}])
    [record] = caplog.records
    assert record.levelname == "WARNING" and "status=conflict" in record.getMessage()
    assert "\n" not in record.getMessage()


@pytest.mark.parametrize("change", [{"occurred_at": "2027-01-04T14:02:10"}, {"id": ""}])
def test_naive_time_and_empty_id_are_rejected(api, match, change):
    [response] = ingest(api, match, [{**KICKOFF, **change}])
    assert response.status_code == 422
    assert get_state(api, match)["events"] == []


def test_same_instant_in_another_utc_offset_is_a_duplicate(api, match):
    _, again = ingest(api, match, [KICKOFF, {**KICKOFF, "occurred_at": "2027-01-04T19:32:10+05:30"}])
    assert (again.status_code, again.json()["status"]) == (200, "duplicate")


def test_concurrent_deliveries_store_the_event_once(api, match):
    with ThreadPoolExecutor(20) as threads:
        responses = threads.map(lambda _: ingest(api, match, [GOAL])[0], range(20))
    assert sorted(r.json()["status"] for r in responses) == ["accepted"] + ["duplicate"] * 19
    assert len(get_state(api, match)["events"]) == 1


def test_connected_client_receives_events_live_in_arrival_order(api, match):
    with listen(api, match) as events:
        ingest(api, match, FEED[:1])
        received = [next(events)]  # the client is now past its replay: the rest can only be live
        ingest(api, match, FEED[1:])
        received += islice(events, 4)
    assert [(e["id"], e["late"]) for e in received] == [
        ("e101", False),
        ("e102", False),
        ("e104", False),
        ("e103", True),
        ("e105", False),
    ]
    seqs = [e["seq"] for e in received]
    assert seqs == sorted(set(seqs))


def test_reconnecting_client_gets_only_what_it_missed(api, match):
    ingest(api, match, FEED)
    with listen(api, match) as events:
        replayed = list(islice(events, 5))
    assert [e["id"] for e in replayed] == ["e101", "e102", "e104", "e103", "e105"]

    cursor = str(replayed[2]["seq"])
    for resume in ({"headers": {"Last-Event-ID": cursor}}, {"params": {"last_event_id": cursor}}):
        with listen(api, match, **resume) as events:
            assert list(islice(events, 2)) == replayed[3:]


def test_no_gap_or_repeat_when_connecting_during_ingest(api, match):
    burst = [{**KICKOFF, "id": f"b{n}"} for n in range(100)]

    def read_burst():
        with listen(api, match) as events:
            return [e["seq"] for e in islice(events, len(burst))]

    # 25 clients connect while 100 events are written, so their switch from replay to live
    # overlaps with writes. 50 threads: waiting clients must leave some free for the ingest.
    with ThreadPoolExecutor(50) as threads:
        clients = []
        for n, event in enumerate(burst):
            threads.submit(ingest, api, match, [event])
            if n % 4 == 0:
                clients.append(threads.submit(read_burst))
    stored = sorted(e["seq"] for e in get_state(api, match)["events"])
    assert len(stored) == len(burst)
    for client in clients:
        assert client.result() == stored


def test_listener_does_not_see_another_match(api, match):
    other = f"{match}-other"
    with listen(api, other) as events:
        ingest(api, other, [KICKOFF])
        next(events)
        ingest(api, match, FEED)
        ingest(api, other, [{**KICKOFF, "id": "own"}])
        assert next(events)["id"] == "own"  # a leaked event would have arrived first
    assert [e["id"] for e in get_state(api, other)["events"]] == ["e101", "own"]


def test_non_integer_cursor_is_rejected(api, match):
    assert api.get(f"{match}/stream", params={"last_event_id": "abc"}).status_code == 400


def test_changed_value_of_another_json_type_is_a_conflict_not_a_duplicate(api, match):
    # 1 == True in Python, so the comparison has to be made on the JSON values
    assert ingest(api, match, [{**KICKOFF, "data": {"v": 1}}])[0].status_code == 201
    assert ingest(api, match, [{**KICKOFF, "data": {"v": True}}])[0].json()["status"] == "conflict"


@pytest.mark.parametrize(
    "body",
    [
        '{"id": "a\\u0000", "type": "goal", "occurred_at": "2027-01-04T14:00:00Z"}',
        '{"id": "a", "type": "goal", "occurred_at": "2027-01-04T14:00:00Z", "data": {"v": "\\u0000"}}',
        '{"id": "a", "type": "goal", "occurred_at": "2027-01-04T14:00:00Z", "data": {"v": NaN}}',
        '{"id": "a", "type": "goal", "occurred_at": "0001-01-01T00:00:00+14:00"}',
    ],
)
def test_event_that_postgres_cannot_store_is_rejected_not_a_server_error(api, match, body):
    response = api.post(f"{match}/events", content=body, headers={"content-type": "application/json"})
    assert response.status_code == 422
    assert get_state(api, match)["events"] == []


def test_cached_state_is_never_stale(api, match):
    cancellation = next(event for event in FEED if event["type"] == "goal_cancelled")
    ingest(api, match, [KICKOFF])
    assert get_state(api, match)["score"] == {"home": 0, "away": 0}  # now cached

    for event, home_score in [(GOAL, 1), (cancellation, 0)]:
        [response] = ingest(api, match, [event])
        state = get_state(api, match)
        assert state["revision"] == response.json()["seq"]
        assert state["score"]["home"] == home_score
    assert state["events"][1]["cancelled_by"] == cancellation["id"]


def test_unchanged_match_is_folded_once_and_never_mixed_up_with_another(api, match, monkeypatch):
    folded = []

    def counting(match_id, events):
        folded.append(match_id)
        return build_state(match_id, events)

    monkeypatch.setattr(main, "build_state", counting)
    other = f"{match}-other"
    ingest(api, match, [KICKOFF, GOAL])
    ingest(api, other, [KICKOFF])

    for _ in range(3):
        assert [event["id"] for event in get_state(api, match)["events"]] == [KICKOFF["id"], GOAL["id"]]
        assert [event["id"] for event in get_state(api, other)["events"]] == [KICKOFF["id"]]
    assert folded == [match.split("/")[-1], other.split("/")[-1]]


def test_asking_for_unknown_matches_does_not_grow_the_cache(api, match):
    before = set(main.app.state.states)
    for number in range(50):
        assert get_state(api, f"{match}-{number}")["events"] == []
    assert set(main.app.state.states) == before


@pytest.mark.parametrize("path", ["state", "stream"])
def test_match_id_that_postgres_cannot_hold_is_rejected_not_a_server_error(api, path):
    assert api.get(f"/matches/a%00b/{path}").status_code == 422
