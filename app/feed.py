"""Parser for the provider's text feed."""
import re
from datetime import date, datetime, time, timezone

LINE = re.compile(r"(\d\d:\d\d:\d\d) id=(\S+) (\S+)(?: (.+))?")
# trailing "(...)" is commentary added to the feed, not event data
ANNOTATION = re.compile(r"\s*\([^()]*\)$")
DETAIL = re.compile(r"(?P<team>home|away)|player (?P<player>.+)|score (?P<score>\d+-\d+)|(?P<key>\w+)=(?P<value>.+)")


def parse_line(line: str, match_date: date) -> dict | None:
    text = line.strip()
    if not text:
        return None
    error = f"malformed feed line: {line!r}"
    match = LINE.fullmatch(ANNOTATION.sub("", text))
    if not match:
        raise ValueError(error)
    clock, event_id, type_, details = match.groups()

    data = {}
    for part in details.split(",") if details else []:
        detail = DETAIL.fullmatch(part.strip())
        if not detail:
            raise ValueError(error)
        if detail["key"]:
            data[detail["key"]] = detail["value"]
        else:
            data[detail.lastgroup] = detail[detail.lastgroup]

    try:
        # The feed carries neither date nor timezone: the caller gives the date, we assume UTC.
        occurred_at = datetime.combine(match_date, time.fromisoformat(clock), timezone.utc)
    except ValueError:
        raise ValueError(error) from None
    return {"id": event_id, "type": type_, "occurred_at": occurred_at.isoformat(), "data": data}
