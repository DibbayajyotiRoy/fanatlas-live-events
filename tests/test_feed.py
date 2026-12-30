"""The provider's text lines become events."""

from datetime import date

import pytest

from app.feed import parse_line

GOAL = ("e102", "goal", "14:21:44", {"team": "home", "player": "A", "score": "1-0"})


@pytest.mark.parametrize(
    "line, expected",
    [
        ("14:02:10 id=e101 kickoff", ("e101", "kickoff", "14:02:10", {})),
        ("14:21:44 id=e102 goal home, player A, score 1-0", GOAL),
        ("14:21:44 id=e102 goal home, player A, score 1-0 (delivered again)", GOAL),
        (
            "14:23:05 id=e104 yellow_card away, player B",
            ("e104", "yellow_card", "14:23:05", {"team": "away", "player": "B"}),
        ),
        ("14:22:50 id=e103 substitution (arrives after e104)", ("e103", "substitution", "14:22:50", {})),
        (
            "14:24:30 id=e105 goal_cancelled ref=e102, reason=VAR",
            ("e105", "goal_cancelled", "14:24:30", {"ref": "e102", "reason": "VAR"}),
        ),
    ],
)
def test_each_feed_line_is_parsed_and_its_annotation_dropped(line, expected):
    id_, type_, clock, data = expected
    assert parse_line(line, date(2027, 1, 4)) == {
        "id": id_,
        "type": type_,
        "occurred_at": f"2027-01-04T{clock}+00:00",
        "data": data,
    }


def test_blank_line_is_skipped():
    assert parse_line("  \n", date(2027, 1, 4)) is None


@pytest.mark.parametrize(
    "line",
    [
        "kickoff",
        "14:02:10 e101 kickoff",
        "14:02:10 id=e101",
        "25:00:00 id=e101 kickoff",
        "14:21:44 id=e102 goal sideways",
    ],
)
def test_malformed_line_is_rejected(line):
    with pytest.raises(ValueError):
        parse_line(line, date(2027, 1, 4))
