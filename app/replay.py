"""Post a feed file to the API in file (= arrival) order, then print the final state."""

import argparse
import json
import os
import urllib.error
import urllib.request
from datetime import date

from app.feed import parse_line


def post(url: str, event: dict, token: str) -> dict:
    headers = {"Content-Type": "application/json", "Authorization": f"Bearer {token}"}
    request = urllib.request.Request(url, json.dumps(event).encode(), headers)
    try:
        with urllib.request.urlopen(request) as response:
            return json.load(response)
    except urllib.error.HTTPError as error:
        if error.code != 409:  # a conflict is a result to report, anything else is a failure
            raise
        return json.load(error)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("feed")
    parser.add_argument("--match", default="demo")
    parser.add_argument("--date", type=date.fromisoformat, default=date(2027, 1, 4))
    parser.add_argument("--url", default="http://localhost:8000")
    token = os.environ.get("INGEST_TOKEN")
    parser.add_argument("--token", default=token, required=not token, help="default: $INGEST_TOKEN")
    args = parser.parse_args()
    base = f"{args.url}/matches/{args.match}"

    with open(args.feed, encoding="utf-8") as feed:
        for line in feed:
            event = parse_line(line, args.date)
            if event:
                result = post(f"{base}/events", event, args.token)
                print(f"{event['id']} {result['status']} seq={result['seq']}")

    with urllib.request.urlopen(f"{base}/state") as response:
        print(json.dumps(json.load(response), indent=2))


if __name__ == "__main__":
    main()
