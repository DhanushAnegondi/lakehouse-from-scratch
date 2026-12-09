"""Capture N Wikimedia recentchange events into a small JSONL fixture (stdlib only).

Usage: python scripts/capture_fixture.py [out_path] [count]
`user` is pseudonymised to `user_hash`; `comment` and `parsedcomment` are dropped.
"""

import hashlib
import json
import sys
import urllib.request

URL = "https://stream.wikimedia.org/v2/stream/recentchange"
UA = "lakelog-fixture/0.1 (portfolio project)"


def slim(ev: dict, cursor: str | None) -> dict:
    meta, length, rev = ev.get("meta", {}), ev.get("length") or {}, ev.get("revision") or {}
    return {
        "meta": {k: meta[k] for k in ("id", "dt", "offset", "partition") if k in meta},
        "id": ev.get("id"),
        "type": ev.get("type"),
        "namespace": ev.get("namespace"),
        "title": ev.get("title"),
        "wiki": ev.get("wiki"),
        "bot": ev.get("bot"),
        "minor": ev.get("minor"),
        "length": {"old": length.get("old"), "new": length.get("new")},
        "revision": {"old": rev.get("old"), "new": rev.get("new")},
        "timestamp": ev.get("timestamp"),
        "server_name": ev.get("server_name"),
        "user_hash": hashlib.sha256(ev.get("user", "").encode()).hexdigest()[:12],
        "_cursor": cursor,
    }


def events(resp):
    cursor = None
    for raw in resp:
        line = raw.decode().rstrip("\n")
        if line.startswith("id: "):
            cursor = line[4:]
        elif line.startswith("data: "):
            yield json.loads(line[6:]), cursor


def main(out: str = "tests/fixtures/recentchange.jsonl", n: int = 300) -> None:
    req = urllib.request.Request(URL, headers={"User-Agent": UA, "Accept": "text/event-stream"})
    seen: set[str] = set()
    with urllib.request.urlopen(req, timeout=60) as resp, open(out, "w") as f:
        for ev, cursor in events(resp):
            mid = ev.get("meta", {}).get("id")
            if mid in seen:
                continue
            seen.add(mid)
            f.write(json.dumps(slim(ev, cursor), separators=(",", ":")) + "\n")
            if len(seen) == n:
                break


if __name__ == "__main__":
    main(*(sys.argv[1:2] + [int(a) for a in sys.argv[2:3]]))
