# Data source: Wikimedia EventStreams `recentchange`

## Candidates

Shortlisted from the public-apis list (browsed with agent-browser) plus Wikimedia, which is not listed there.

| Candidate | Key needed | Volume | Event time | Unique id | Replay | Licence |
|---|---|---|---|---|---|---|
| **Wikimedia EventStreams `recentchange`** | No | ~10-50 events/s, continuous | `meta.dt` (ISO-8601 UTC), `timestamp` | `meta.id` (UUID), `id` (rcid) | Yes: SSE `Last-Event-ID` cursor and `since` param (history kept about 7 days) | CC0 for the stream data; see below |
| USGS Earthquake feeds | No | ~10-100 events/day (too low) | `properties.time` | feature `id` | Query API by time range, no streaming | US public domain |
| OpenSky Network | No (rate-limited) | Snapshots of aircraft states | `time` | `icao24` (not unique per event) | Current state only, history needs an account | Research and non-commercial terms |
| Open-Meteo | No | Forecast and archive grids, not events | hourly timestamps | none (location + time) | Archive API | CC BY 4.0, non-commercial free tier |

## Pick and why

Wikimedia `recentchange`. It is the only candidate that is a true high-rate event stream with a stable
per-event id, an event timestamp, a natural partition column (`wiki`) and a resume cursor. That gives micro-batch
commits, idempotent `txn` writes and replay to exercise. Runner-up: USGS earthquakes (clean ids and time-range
backfill, but far too low volume for concurrent-writer and small-file tests).

## Fixture fields

File: `tests/fixtures/recentchange.jsonl`, 300 events, one JSON object per line.

| Field | Type | Notes |
|---|---|---|
| `meta.id` | string (UUID) | unique event id, dedupe key |
| `meta.dt` | string, ISO-8601 UTC | event time |
| `meta.offset`, `meta.partition` | int | Kafka position behind the stream |
| `id` | int | recentchange id |
| `type` | string | `edit`, `new`, `log`, `categorize` |
| `namespace` | int | |
| `title` | string | |
| `wiki` | string | partition candidate |
| `bot` | bool | |
| `minor` | bool or null | null for non-edit types |
| `length.old`, `length.new` | int or null | null for `categorize`/`log` |
| `revision.old`, `revision.new` | int or null | null for `categorize`/`log` |
| `timestamp` | int, epoch seconds | |
| `server_name` | string | |
| `user_hash` | string, 12 hex | pseudonymised user |
| `_cursor` | string | SSE `id:` line (JSON), resume token |

Nulls are real, not defects: only edit and new events carry sizes and revisions.
Note the 300 events span only a few seconds of stream time.

## Licence

Wikimedia states that data from EventStreams is available under CC0
(https://wikitech.wikimedia.org/wiki/Event_Platform/EventStreams, section on usage and rules; verify the current wording
there before redistributing). Clients should send a descriptive User-Agent. Page titles are user-generated content
about public pages.

## PII handling

`user` (an editor name or IP address) is replaced by `user_hash` = first 12 hex chars of sha256(user). This is
pseudonymisation, not anonymisation: common names could be guessed by hashing candidates, so the hash is for
grouping only and must not be shown as an identity. `comment` and `parsedcomment` (free text, may contain
personal data) are dropped. Anonymous editors' IPs are covered by the same hash.

## Recapture

```
python scripts/capture_fixture.py [out_path] [count]   # defaults: tests/fixtures/recentchange.jsonl, 300
```

Stdlib only, needs network. Output changes on each run (live stream), so CI uses the committed fixture and never
the live stream.
