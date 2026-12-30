"""Match state as a pure fold over the event log."""


def build_state(match_id: str, events: list[dict]) -> dict:
    # copies, so the caller's dicts are never touched
    timeline = sorted((dict(e) for e in events), key=lambda e: (e["occurred_at"], e["seq"]))
    goal_ids = {e["id"] for e in timeline if e["type"] == "goal"}
    warnings = []

    # Cancellations are collected before scoring, so one that precedes its goal still applies.
    cancelled = {}  # goal id -> id of the cancelling event
    for event in timeline:
        if event["type"] == "goal_cancelled":
            ref = event["data"].get("ref")
            # data is arbitrary JSON: ref may not even be a string
            if isinstance(ref, str) and ref in goal_ids:
                cancelled.setdefault(ref, event["id"])
            else:
                warnings.append(f"goal_cancelled {event['id']}: ref {ref!r} does not match a goal")

    # The score is always derived; the provider's "score" field is not trusted.
    score = {"home": 0, "away": 0}
    for event in timeline:
        if event["type"] != "goal":
            continue
        team = event["data"].get("team")
        if event["id"] in cancelled:
            event["cancelled_by"] = cancelled[event["id"]]
        if team not in ("home", "away"):
            warnings.append(f"goal {event['id']}: no valid team, not counted")
        elif event["id"] not in cancelled:
            score[team] += 1

    return {
        "match_id": match_id,
        "revision": max((e["seq"] for e in timeline), default=0),
        "score": score,
        "events": timeline,
        "warnings": warnings,
    }
