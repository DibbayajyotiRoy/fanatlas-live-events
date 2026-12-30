"""Match state is a pure function of the stored events; no database needed."""

from copy import deepcopy
from datetime import datetime
from itertools import permutations

from app.state import build_state


def event(seq, id_, type_, clock, **data):
    occurred_at = datetime.fromisoformat(f"2027-01-04T{clock}+00:00")
    return {"seq": seq, "id": id_, "type": type_, "occurred_at": occurred_at, "data": data, "late": False}


FEED = [  # in arrival order, without the redelivery
    event(1, "e101", "kickoff", "14:02:10"),
    event(2, "e102", "goal", "14:21:44", team="home", player="A", score="1-0"),
    event(3, "e104", "yellow_card", "14:23:05", team="away", player="B"),
    event(4, "e103", "substitution", "14:22:50"),
    event(5, "e105", "goal_cancelled", "14:24:30", ref="e102", reason="VAR"),
]


def ids(state):
    return [e["id"] for e in state["events"]]


def cancellations(state):
    return {e["id"]: e["cancelled_by"] for e in state["events"] if "cancelled_by" in e}


def test_every_arrival_order_gives_the_required_end_state():
    # Includes the feed's own order, and every order where the cancellation precedes its goal.
    for arrival in permutations(FEED):
        state = build_state("m", [{**e, "seq": seq} for seq, e in enumerate(arrival, start=1)])
        assert state["score"] == {"home": 0, "away": 0}
        assert ids(state) == ["e101", "e102", "e103", "e104", "e105"]
        assert cancellations(state) == {"e102": "e105"}
        assert state["warnings"] == []
        assert state["revision"] == 5


def test_cancellation_removes_only_the_goal_it_references():
    goals = [
        event(1, "g1", "goal", "14:10:00", team="home"),
        event(2, "g2", "goal", "14:20:00", team="home"),
        event(3, "g3", "goal", "14:30:00", team="away"),
    ]
    assert build_state("m", goals)["score"] == {"home": 2, "away": 1}

    state = build_state("m", [*goals, event(4, "c1", "goal_cancelled", "14:31:00", ref="g1")])
    assert state["score"] == {"home": 1, "away": 1}
    assert cancellations(state) == {"g1": "c1"}


def test_events_that_cannot_be_applied_change_no_score_and_are_reported():
    state = build_state(
        "m",
        [
            event(1, "g1", "goal", "14:10:00", team="home"),
            event(2, "unknown-ref", "goal_cancelled", "14:11:00", ref="nope"),
            event(3, "missing-ref", "goal_cancelled", "14:12:00"),
            event(4, "no-team", "goal", "14:13:00"),
            event(5, "bad-team", "goal", "14:14:00", team="referee"),
        ],
    )
    assert state["score"] == {"home": 1, "away": 0}
    assert len(state["warnings"]) == 4
    for id_ in ("unknown-ref", "missing-ref", "no-team", "bad-team"):
        assert any(id_ in warning for warning in state["warnings"])


def test_same_second_events_are_ordered_by_seq():
    first, second = event(1, "z", "corner", "14:10:00"), event(2, "a", "corner", "14:10:00")
    assert ids(build_state("m", [second, first])) == ["z", "a"]


def test_unknown_event_type_is_kept_without_affecting_the_score():
    state = build_state("m", [event(1, "x", "drone_on_pitch", "14:10:00", team="home")])
    assert ids(state) == ["x"]
    assert state["score"] == {"home": 0, "away": 0}


def test_input_is_not_mutated():
    events = deepcopy(FEED)
    build_state("m", events)
    assert events == FEED


def test_match_without_events():
    assert build_state("m", []) == {
        "match_id": "m",
        "revision": 0,
        "score": {"home": 0, "away": 0},
        "events": [],
        "warnings": [],
    }
