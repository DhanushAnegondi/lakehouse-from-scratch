import hashlib
import io
import itertools
import json
import logging
import urllib.error
import urllib.request
from email.message import Message
from pathlib import Path
from typing import Any

import pyarrow as pa
import pytest

from jobs.ingest_wikimedia import (
    SCHEMA,
    FixtureSource,
    SourceGap,
    SourceRefused,
    SseSource,
    advance_cursor,
    clean,
    ingest,
    main,
)
from lakelog.actions import Txn, Version
from lakelog.errors import Conflict
from lakelog.log import load_snapshot, read_commit
from lakelog.store import MemoryStore
from lakelog.table import Table
from tests.builders import log_key
from tests.conftest import FIXTURE_PATH
from tests.pipeline import (
    APP,
    HOUR,
    IDS,
    LINES,
    KillAt,
    Killed,
    Listed,
    Paced,
    Ticker,
    counts,
    cursor,
    cursor_ms,
    dt_ms,
    ingest_txns,
    iso,
    local_table,
    meta_ids,
    orphans,
    resent,
)

URL = "https://stream.wikimedia.org/v2/stream/recentchange"
CONTACT = "ops@example.org"
PAIR = pa.struct([pa.field("old", pa.int64()), pa.field("new", pa.int64())])
EXPECTED_SCHEMA = pa.schema(
    [
        pa.field(
            "meta",
            pa.struct(
                [
                    pa.field("id", pa.string(), nullable=False),
                    pa.field("dt", pa.string(), nullable=False),
                    pa.field("offset", pa.int64()),
                    pa.field("partition", pa.int64()),
                ]
            ),
            nullable=False,
        ),
        pa.field("id", pa.int64()),
        pa.field("type", pa.string()),
        pa.field("namespace", pa.int64()),
        pa.field("title", pa.string()),
        pa.field("wiki", pa.string()),
        pa.field("bot", pa.bool_()),
        pa.field("minor", pa.bool_()),
        pa.field("length", PAIR),
        pa.field("revision", PAIR),
        pa.field("timestamp", pa.int64()),
        pa.field("server_name", pa.string()),
        pa.field("user_hash", pa.string()),
        pa.field("_cursor", pa.string()),
    ]
)
T0 = 1796843331012


def sse_id(ts: int) -> str:
    return json.dumps(
        [
            {"topic": "eqiad.mediawiki.recentchange", "partition": 0, "offset": -1},
            {"topic": "codfw.mediawiki.recentchange", "partition": 0, "timestamp": ts},
        ]
    )


RAW: dict[str, Any] = {
    "$schema": "/mediawiki/recentchange/1.0.0",
    "meta": {
        "uri": "https://en.wikipedia.org/wiki/Example",
        "request_id": "r-1",
        "id": "0b6b1e7e-5c1a-4d0e-9a51-2f7c1d1e0a01",
        "dt": "2026-12-09T19:08:51Z",
        "domain": "en.wikipedia.org",
        "stream": "mediawiki.recentchange",
        "topic": "codfw.mediawiki.recentchange",
        "partition": 0,
        "offset": 2230017624,
    },
    "id": 42,
    "type": "edit",
    "namespace": 0,
    "title": "Example",
    "comment": "fix typo",
    "parsedcomment": "fix typo",
    "timestamp": 1796843331,
    "user": "Alice",
    "bot": False,
    "minor": True,
    "patrolled": True,
    "length": {"old": 100, "new": 104},
    "revision": {"old": 7, "new": 8},
    "server_url": "https://en.wikipedia.org",
    "server_name": "en.wikipedia.org",
    "server_script_path": "/w",
    "wiki": "enwiki",
}
CLEANED: dict[str, Any] = {
    "meta": {
        "id": "0b6b1e7e-5c1a-4d0e-9a51-2f7c1d1e0a01",
        "dt": "2026-12-09T19:08:51.000Z",
        "offset": 2230017624,
        "partition": 0,
    },
    "id": 42,
    "type": "edit",
    "namespace": 0,
    "title": "Example",
    "wiki": "enwiki",
    "bot": False,
    "minor": True,
    "length": {"old": 100, "new": 104},
    "revision": {"old": 7, "new": 8},
    "timestamp": 1796843331,
    "server_name": "en.wikipedia.org",
    "user_hash": hashlib.sha256(b"Alice").hexdigest()[:12],
    "_cursor": sse_id(T0),
}


def test_the_table_schema_is_the_fixtures_with_meta_id_and_dt_required() -> None:
    assert SCHEMA.equals(EXPECTED_SCHEMA)


def test_clean_pseudonymises_drops_and_flattens() -> None:
    assert clean(RAW, sse_id(T0)) == CLEANED
    log_entry = {k: v for k, v in RAW.items() if k not in ("length", "revision", "minor")} | {"type": "log"}
    nulls = {"old": None, "new": None}
    assert clean(log_entry, sse_id(T0)) == CLEANED | {
        "type": "log",
        "minor": None,
        "length": nulls,
        "revision": nulls,
    }


DROPPED: dict[str, dict[str, Any]] = {
    "canary": RAW | {"meta": RAW["meta"] | {"domain": "canary"}},
    "no-meta-id": RAW | {"meta": {k: v for k, v in RAW["meta"].items() if k != "id"}},
    "no-meta": {k: v for k, v in RAW.items() if k != "meta"},
    "unparsable-dt": RAW | {"meta": RAW["meta"] | {"dt": "yesterday"}},
    "namespace-not-an-int": RAW | {"namespace": "zero"},
    "title-not-a-string": RAW | {"title": 17},
    "title-with-a-lone-surrogate": RAW | {"title": "T\ud800"},
    "dt-before-year-1-in-utc": RAW | {"meta": RAW["meta"] | {"dt": "0001-01-01T00:00:00+05:00"}},
    "dt-after-year-9999-in-utc": RAW | {"meta": RAW["meta"] | {"dt": "9999-12-31T23:59:59-05:00"}},
    "length-false": RAW | {"length": False},
    "length-zero": RAW | {"length": 0},
    "revision-empty-string": RAW | {"revision": ""},
    "revision-empty-list": RAW | {"revision": []},
}


@pytest.mark.parametrize("raw", DROPPED.values(), ids=DROPPED.keys())
def test_clean_drops_canaries_and_malformed_events(raw: dict[str, Any]) -> None:
    assert clean(raw, sse_id(T0)) is None


def test_clean_zero_pads_a_year_below_1000_so_dt_strings_stay_ordered() -> None:
    early = clean(RAW | {"meta": RAW["meta"] | {"dt": "0500-01-01T00:00:00+00:00"}}, sse_id(T0))
    assert early is not None
    assert early["meta"]["dt"] == "0500-01-01T00:00:00.000Z"
    assert early["meta"]["dt"] < CLEANED["meta"]["dt"]


def test_clean_hashes_a_user_name_holding_a_lone_surrogate() -> None:
    hashed = hashlib.sha256(b"\xed\xa0\x80").hexdigest()[:12]  # U+D800 as surrogatepass UTF-8
    assert clean(RAW | {"user": "\ud800"}, sse_id(T0)) == CLEANED | {"user_hash": hashed}


def test_clean_is_idempotent_on_the_fixture() -> None:
    cleaned = [clean(line, line["_cursor"]) for line in LINES]
    assert cleaned == LINES
    assert pa.Table.from_pylist(cleaned, schema=SCHEMA).to_pylist() == LINES


class Stream:
    status = 200

    def __init__(self, data: bytes, end: BaseException | None = None) -> None:
        self.lines = io.BytesIO(data).readlines()
        self.end = end

    def __enter__(self) -> "Stream":
        return self

    def __exit__(self, *exc: object) -> None:
        return None

    def close(self) -> None:
        return None

    def getcode(self) -> int:
        return 200

    def readline(self, *args: object) -> bytes:
        if self.lines:
            return self.lines.pop(0)
        if self.end is not None:
            end, self.end = self.end, None
            raise end
        return b""

    def read(self, *args: object) -> bytes:
        data = b"".join(self.lines)
        self.lines = []
        return data or self.readline()

    def __iter__(self) -> Any:
        while line := self.readline():
            yield line


class Opener:
    def __init__(self, *responses: Stream | BaseException) -> None:
        self.responses = list(responses)
        self.requests: list[urllib.request.Request] = []
        self.timeouts: list[float | None] = []

    def __call__(self, request: urllib.request.Request, timeout: float | None = None) -> Stream:
        assert self.responses, "the source opened more connections than the test scripted"
        self.requests.append(request)
        self.timeouts.append(timeout)
        response = self.responses.pop(0)
        if isinstance(response, BaseException):
            raise response
        return response

    def header(self, i: int, name: str) -> str | None:
        return {k.lower(): v for k, v in self.requests[i].header_items()}.get(name.lower())


class Sleeps(list[float]):
    def __call__(self, seconds: float) -> None:
        self.append(seconds)


def event(n: int, ts: int) -> dict[str, Any]:
    meta = {"id": f"event-{n}", "dt": iso(ts - 1), "domain": "en.wikipedia.org", "partition": 0, "offset": n}
    return {"meta": meta, "type": "edit", "title": f"T{n}", "user": "Alice"}


def frame(n: int, ts: int) -> bytes:
    return f"event: message\nid: {sse_id(ts)}\ndata: {json.dumps(event(n, ts))}\n\n".encode()


def refused(code: int) -> urllib.error.HTTPError:
    return urllib.error.HTTPError(URL, code, "refused", Message(), None)


def test_sse_resumes_with_a_lookback_and_user_agent() -> None:
    ts = [T0 + 10 * n for n in range(5)]
    opener = Opener(
        Stream(b":ok\n\n" + frame(0, ts[0]) + frame(1, ts[1]) + frame(2, ts[2])),
        Stream(frame(3, ts[3]), end=TimeoutError("read timed out")),
        refused(429),
        Stream(frame(4, ts[4])),
    )
    sleeps = Sleeps()
    source = SseSource(CONTACT, lookback_ms=5000, since="2026-12-09T19:00:00Z", opener=opener, sleep=sleeps)
    got = list(itertools.islice(source.events(None), 5))
    assert [e["meta"]["id"] for _, e in got] == [f"event-{n}" for n in range(5)]
    assert [i for i, _ in got] == [sse_id(t) for t in ts]
    assert len(opener.requests) == 4
    assert all(r.full_url.startswith(URL) for r in opener.requests)
    assert "since=" in opener.requests[0].full_url
    assert not any("since=" in r.full_url for r in opener.requests[1:])
    assert opener.header(0, "Last-Event-ID") is None
    resumed = [json.loads(opener.header(i, "Last-Event-ID") or "null") for i in (1, 2, 3)]
    assert resumed == [json.loads(sse_id(t - 5000)) for t in (ts[2], ts[3], ts[3])]
    agents = [opener.header(i, "User-Agent") or "" for i in range(4)]
    assert all(a.startswith("lakelog-ingest/") and CONTACT in a for a in agents)
    assert [opener.header(i, "Accept") for i in range(4)] == ["text/event-stream"] * 4
    assert opener.timeouts == [60] * 4
    assert sleeps
    assert all(0 < s <= 60 for s in sleeps)


@pytest.mark.parametrize("code", [400, 403, 404])
def test_sse_stops_on_refusal(code: int) -> None:
    source = SseSource(CONTACT, opener=Opener(refused(code)), sleep=Sleeps())
    with pytest.raises(SourceRefused):
        next(iter(source.events(None)))


@pytest.mark.parametrize("code", [500, 503])
def test_sse_reconnects_on_a_server_error(code: int) -> None:
    sleeps = Sleeps()
    source = SseSource(CONTACT, opener=Opener(refused(code), Stream(frame(0, T0))), sleep=sleeps)
    assert next(iter(source.events(None)))[1]["meta"]["id"] == "event-0"
    assert sleeps == [1.0]


def test_sse_yields_a_too_deeply_nested_frame_as_an_empty_event() -> None:
    deep = f"id: {sse_id(T0)}\ndata: {'[' * 100_000}\n\n".encode()
    source = SseSource(CONTACT, opener=Opener(Stream(deep)), sleep=Sleeps())
    assert next(iter(source.events(None))) == (sse_id(T0), {})


def test_sse_stops_on_a_gap_unless_accepted(caplog: pytest.LogCaptureFixture) -> None:
    caplog.set_level(logging.DEBUG)
    late = T0 + 2 * HOUR
    opener = Opener(Stream(frame(0, late)))
    source = SseSource(CONTACT, lookback_ms=5000, opener=opener, sleep=Sleeps())
    with pytest.raises(SourceGap):
        next(iter(source.events(sse_id(T0))))
    assert json.loads(opener.header(0, "Last-Event-ID") or "null") == json.loads(sse_id(T0 - 5000))
    gaps = [
        r
        for r in caplog.records
        if r.levelno == logging.WARNING
        and ("source_gap" in r.getMessage() or r.__dict__.get("lakelog", {}).get("outcome") == "source_gap")
    ]
    assert len(gaps) == 1
    accepting = SseSource(CONTACT, accept_gap=True, opener=Opener(Stream(frame(0, late))), sleep=Sleeps())
    assert next(iter(accepting.events(sse_id(T0))))[1]["meta"]["id"] == "event-0"
    near = SseSource(CONTACT, opener=Opener(Stream(frame(0, T0 + HOUR // 2))), sleep=Sleeps())
    assert next(iter(near.events(sse_id(T0))))[1]["meta"]["id"] == "event-0"


TOPICS = ("eqiad.mediawiki.recentchange", "codfw.mediawiki.recentchange")


def dc_id(eqiad: int, codfw: int) -> str:
    return json.dumps(
        [
            {"topic": "eqiad.mediawiki.recentchange", "partition": 0, "timestamp": eqiad},
            {"topic": "codfw.mediawiki.recentchange", "partition": 0, "timestamp": codfw},
        ]
    )


def dc_frame(sse: str, n: int, ts: int) -> bytes:
    return f"id: {sse}\ndata: {json.dumps(event(n, ts))}\n\n".encode()


def test_a_quiet_dc_is_no_gap_while_the_other_streams() -> None:
    head = T0 + HOUR + 60_000
    opener = Opener(Stream(dc_frame(dc_id(T0, head - 4000), 0, head - 4000)))
    source = SseSource(CONTACT, lookback_ms=5000, opener=opener, sleep=Sleeps())
    assert next(iter(source.events(dc_id(T0, head))))[1]["meta"]["id"] == "event-0"
    assert json.loads(opener.header(0, "Last-Event-ID") or "null") == json.loads(
        dc_id(T0 - 5000, head - 5000)
    )


def topic_frame(sse: str, n: int, ts: int, dc: int) -> bytes:
    found = event(n, ts)
    found["meta"]["topic"] = TOPICS[dc]
    return f"id: {sse}\ndata: {json.dumps(found)}\n\n".encode()


def test_a_quiet_dcs_rewound_event_does_not_clear_the_gap_check_of_the_active_dc() -> None:
    active = T0 + 2 * HOUR
    replayed = topic_frame(dc_id(T0, active), 0, T0, dc=0)
    gapped = topic_frame(dc_id(T0, T0 + 4 * HOUR), 1, T0 + 4 * HOUR, dc=1)
    source = SseSource(CONTACT, lookback_ms=5000, opener=Opener(Stream(replayed + gapped)), sleep=Sleeps())
    with pytest.raises(SourceGap):
        list(itertools.islice(source.events(dc_id(T0, active)), 2))


def test_a_quiet_dc_waking_after_the_stream_moved_on_is_no_gap() -> None:
    head = T0 + 2 * HOUR
    frames = [
        topic_frame(dc_id(T0, head + 1000), 0, head + 1000, dc=1),
        topic_frame(dc_id(T0, head + 2 * HOUR), 1, head + 2 * HOUR, dc=1),
        topic_frame(dc_id(head + 2 * HOUR + 1000, head + 2 * HOUR), 2, head + 2 * HOUR + 1000, dc=0),
    ]
    source = SseSource(CONTACT, lookback_ms=5000, opener=Opener(Stream(b"".join(frames))), sleep=Sleeps())
    got = list(itertools.islice(source.events(dc_id(T0, head)), 3))
    assert [e["meta"]["id"] for _, e in got] == ["event-0", "event-1", "event-2"]


def test_advance_cursor_keeps_the_later_timestamp_per_partition() -> None:
    eqiad_unseen = sse_id(T0)  # eqiad holds offset -1, codfw timestamp T0
    assert advance_cursor(None, eqiad_unseen) == eqiad_unseen
    assert advance_cursor(eqiad_unseen, eqiad_unseen) == eqiad_unseen
    assert json.loads(advance_cursor(dc_id(T0, T0 + 5000), dc_id(T0, T0 + 3000))) == json.loads(
        dc_id(T0, T0 + 5000)
    )
    assert json.loads(advance_cursor(dc_id(T0, T0 + 5000), dc_id(T0 + 100, T0 + 3000))) == json.loads(
        dc_id(T0 + 100, T0 + 5000)
    )
    assert json.loads(advance_cursor(eqiad_unseen, dc_id(T0 - 9, T0 - 9))) == json.loads(dc_id(T0 - 9, T0))
    assert json.loads(advance_cursor(dc_id(T0 - 9, T0 + 9), eqiad_unseen)) == json.loads(
        dc_id(T0 - 9, T0 + 9)
    )


def test_sse_reconnects_never_walk_the_last_event_id_back() -> None:
    opener = Opener(*(Stream(frame(n, T0 - 5000 * n)) for n in range(4)))
    source = SseSource(CONTACT, lookback_ms=5000, opener=opener, sleep=Sleeps())
    list(itertools.islice(source.events(None), 4))
    sent = [json.loads(opener.header(i, "Last-Event-ID") or "null") for i in (1, 2, 3)]
    assert sent == [json.loads(sse_id(T0 - 5000))] * 3


def test_sse_checks_the_gap_on_the_first_event_with_a_dt() -> None:
    late = T0 + 10 * HOUR
    unparsable = f"id: {sse_id(late)}\ndata: not-json\n\n".encode()
    source = SseSource(CONTACT, opener=Opener(Stream(unparsable + frame(1, late))), sleep=Sleeps())
    with pytest.raises(SourceGap):
        list(itertools.islice(source.events(sse_id(T0)), 2))


def fixture_events(lines: list[dict[str, Any]]) -> list[tuple[str, dict[str, Any]]]:
    return [(line["_cursor"], line) for line in lines]


def batch_sizes(store: MemoryStore) -> list[int]:
    return [c["n"] for c in counts(store, "t")]


def test_batches_close_at_n_or_t() -> None:
    clock = Ticker()
    store = MemoryStore()
    source = Paced(Listed(fixture_events(LINES[:8])), clock, jump_at=LINES[7]["meta"]["id"])
    ingest(store, "t", source, app_id=APP, batch_seconds=10, clock=clock)
    assert batch_sizes(store) == [7, 1]
    assert Table.open(store, "t").scan(Version(1)).num_rows == 7
    by_n = MemoryStore()
    ingest(by_n, "t", Listed(fixture_events(LINES[:7])), app_id=APP, batch_events=3, clock=Ticker())
    assert batch_sizes(by_n) == [3, 3, 1]


def test_no_events_make_no_commit() -> None:
    store = MemoryStore()
    ingest(store, "t", Listed([]), app_id=APP, clock=Ticker())
    assert load_snapshot(store, "t").version == 0


def test_ingest_commits_one_txn_append_per_batch() -> None:
    store = MemoryStore()
    ingest(store, "t", FixtureSource(FIXTURE_PATH, 1000), app_id=APP, batch_events=50, clock=Ticker())
    assert load_snapshot(store, "t").version == 6
    for v in range(1, 7):
        found = read_commit(store, "t", Version(v))
        assert found.info.operation == "append"
        assert [a.version for a in found.actions if isinstance(a, Txn)] == [v]
    table = Table.open(store, "t")
    txn = table.snapshot().txns[APP]
    assert txn.version == 6
    assert json.loads(txn.cursor or "") == {"id": LINES[299]["_cursor"], "n": 50, "dup": 0, "drop": 0}
    assert meta_ids(table) == IDS


def assert_exactly_once(store: MemoryStore, dups: int) -> None:
    assert meta_ids(Table.open(store, "t")) == IDS
    assert [t.version for t in ingest_txns(store, "t")] == list(range(1, len(ingest_txns(store, "t")) + 1))
    found = counts(store, "t")
    assert sum(c["n"] - c["dup"] - c["drop"] for c in found) == 300
    assert sum(c["dup"] for c in found) == dups


def expected_dups(point: str, batch: int, size: int) -> int:
    last_committed = batch if point == "after_commit" else batch - 1
    return resent(size * last_committed - 1) if last_committed else 0


def kill_and_restart(point: str, batch: int, size: int) -> MemoryStore:
    store = MemoryStore()
    with pytest.raises(Killed):
        ingest(
            KillAt(store, "t", point, batch),
            "t",
            FixtureSource(FIXTURE_PATH, 1000),
            app_id=APP,
            batch_events=size,
            clock=Ticker(),
        )
    ingest(store, "t", FixtureSource(FIXTURE_PATH, 1000), app_id=APP, batch_events=size, clock=Ticker())
    return store


@pytest.mark.parametrize("batch", range(1, 7))
@pytest.mark.parametrize("point", ["before_put", "after_put", "after_commit"])
def test_kill_and_restart_is_exactly_once(point: str, batch: int) -> None:
    store = kill_and_restart(point, batch, 50)
    assert_exactly_once(store, expected_dups(point, batch, 50))
    assert len(orphans(store, "t")) == (1 if point == "after_put" else 0)


def test_a_kill_between_two_events_sharing_an_sse_id_loses_neither() -> None:
    assert LINES[16]["_cursor"] == LINES[17]["_cursor"]
    store = kill_and_restart("after_commit", 1, 17)
    assert_exactly_once(store, expected_dups("after_commit", 1, 17))


def test_ingest_resumes_from_the_txn_cursor() -> None:
    store = MemoryStore()
    source = FixtureSource(FIXTURE_PATH, 1000)
    ingest(store, "t", source, app_id=APP, batch_events=50, max_batches=2, clock=Ticker())
    assert [t.version for t in ingest_txns(store, "t")] == [1, 2]
    resumed = Paced(FixtureSource(FIXTURE_PATH, 1000))
    ingest(store, "t", resumed, app_id=APP, batch_events=50, clock=Ticker())
    assert resumed.cursors[0] == LINES[99]["_cursor"]
    assert_exactly_once(store, resent(99))


class RivalLandsBatchFour(MemoryStore):
    def __init__(self) -> None:
        super().__init__()
        self.fired = False

    def put_if_absent(self, key: str, data: bytes) -> None:
        if key == log_key("t", 4) and not self.fired:
            self.fired = True
            rows = pa.Table.from_pylist(LINES[150:200], schema=SCHEMA)
            Table.open(self, "t").append(rows, Txn(APP, 4, cursor(LINES[199], 50)))
        super().put_if_absent(key, data)


def test_a_skipped_append_resumes_from_the_committed_cursor() -> None:
    store = RivalLandsBatchFour()
    clock = Ticker()
    source = Paced(FixtureSource(FIXTURE_PATH, 1000), clock, jump_at=LINES[190]["meta"]["id"])
    ingest(store, "t", source, app_id=APP, batch_events=50, clock=clock)
    assert store.fired
    assert source.cursors[:2] == [None, LINES[199]["_cursor"]]
    fourth = [a for a in read_commit(store, "t", Version(4)).actions if isinstance(a, Txn)]
    assert [json.loads(t.cursor or "") for t in fourth] == [
        {"id": LINES[199]["_cursor"], "n": 50, "dup": 0, "drop": 0}
    ]
    assert meta_ids(Table.open(store, "t")) == IDS
    assert [t.version for t in ingest_txns(store, "t")] == list(range(1, len(ingest_txns(store, "t")) + 1))


def committed_ms(store: MemoryStore) -> int:
    return cursor_ms(json.loads(load_snapshot(store, "t").txns[APP].cursor or "")["id"])


def test_a_crash_after_every_first_commit_never_moves_the_cursor_back() -> None:
    store = MemoryStore()
    source = FixtureSource(FIXTURE_PATH, 2500)
    ingest(store, "t", source, app_id=APP, batch_events=9, max_batches=20, clock=Ticker())
    stamps = [committed_ms(store)]
    for _ in range(4):
        top = load_snapshot(store, "t").version
        with pytest.raises(Killed):
            ingest(KillAt(store, "t", "after_commit", top + 1), "t", source, app_id=APP, batch_events=9)
        stamps.append(committed_ms(store))
    assert stamps == sorted(stamps)
    ids = meta_ids(Table.open(store, "t"))
    assert ids == sorted(set(ids))


def dc_stamps(store: MemoryStore) -> dict[str, int]:
    sse = json.loads(load_snapshot(store, "t").txns[APP].cursor or "")["id"]
    return {e["topic"]: e["timestamp"] for e in json.loads(sse) if "timestamp" in e}


def test_a_replayed_batch_never_moves_any_dc_cursor_back() -> None:
    store = MemoryStore()
    source = FixtureSource(FIXTURE_PATH, 100)
    ingest(store, "t", source, app_id=APP, batch_events=50, clock=Ticker())
    before = dc_stamps(store)
    assert len(before) == 2
    top = load_snapshot(store, "t").version
    with pytest.raises(Killed):
        ingest(KillAt(store, "t", "after_commit", top + 1), "t", source, app_id=APP, batch_events=50)
    assert load_snapshot(store, "t").version == top + 1
    after = dc_stamps(store)
    assert all(after[t] >= before[t] for t in before)


def test_the_committed_cursor_keeps_each_dcs_newest_timestamp() -> None:
    store = MemoryStore()
    a, b, c = LINES[:3]
    ingest(store, "t", Listed([(dc_id(T0 + 10, T0), a), (dc_id(T0, T0 + 10), b)]), app_id=APP, clock=Ticker())
    assert dc_stamps(store) == dict(zip(TOPICS, (T0 + 10, T0 + 10), strict=True))
    ingest(store, "t", Listed([(dc_id(T0 + 5, T0 + 5), c)]), app_id=APP, clock=Ticker())
    assert dc_stamps(store) == dict(zip(TOPICS, (T0 + 10, T0 + 10), strict=True))


class RivalWinsEveryClaim(MemoryStore):
    busy = False

    def put_if_absent(self, key: str, data: bytes) -> None:
        if key.startswith("t/_log/") and key != log_key("t", 0) and not self.busy:
            self.busy = True
            empty = pa.Table.from_pylist([], schema=SCHEMA)
            Table.open(self, "t").append(empty, Txn(APP, int(Path(key).stem), cursor(LINES[0], 0)))
            self.busy = False
        super().put_if_absent(key, data)


@pytest.mark.timeout(20)
def test_a_twin_stops_on_its_second_skipped_append(monkeypatch: pytest.MonkeyPatch) -> None:
    store = RivalWinsEveryClaim()
    with pytest.raises(Conflict) as stopped:
        ingest(store, "t", FixtureSource(FIXTURE_PATH, 1000), app_id=APP, batch_events=50, clock=Ticker())
    assert stopped.value.kind == "ConcurrentTransaction"
    assert [t.version for t in ingest_txns(store, "t")] == [1, 2]
    monkeypatch.setattr("jobs.ingest_wikimedia.store_at", lambda uri: (RivalWinsEveryClaim(), "t"))
    assert main(["--table", "t", "--app-id", APP, "--source", "fixture"]) == 2


def test_redelivery_inside_and_across_batches_is_dropped() -> None:
    a, b, c = LINES[0], LINES[1], LINES[2]
    store = MemoryStore()
    source = Listed(fixture_events([a, b, a, b, c]))
    ingest(store, "t", source, app_id=APP, batch_events=3, clock=Ticker())
    assert meta_ids(Table.open(store, "t")) == sorted(r["meta"]["id"] for r in (a, b, c))
    assert counts(store, "t") == [
        {"id": a["_cursor"], "n": 3, "dup": 1, "drop": 0},
        {"id": c["_cursor"], "n": 2, "dup": 1, "drop": 0},
    ]


def test_an_unexpected_value_error_exits_one_for_a_restart(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    def broken(*args: object, **kwargs: object) -> None:
        raise ValueError("a bug, not a stop")

    monkeypatch.setattr("jobs.ingest_wikimedia.ingest", broken)
    assert main(["--table", str(tmp_path / "t"), "--source", "fixture"]) == 1


@pytest.mark.parametrize("spec", ["fixtur", "live:x", "live"])
def test_a_bad_source_flag_exits_two(monkeypatch: pytest.MonkeyPatch, spec: str) -> None:
    monkeypatch.delenv("LAKELOG_CONTACT", raising=False)
    assert main(["--table", "t", "--source", spec]) == 2


def write_lines(path: Path, lines: list[dict[str, Any]]) -> Path:
    path.write_text("".join(json.dumps(line) + "\n" for line in lines))
    return path


def without_ids(dropped: int) -> list[dict[str, Any]]:
    lines = [dict(line) for line in LINES[:100]]
    for i in range(0, 9 * dropped, 9):
        lines[i]["meta"] = {k: v for k, v in lines[i]["meta"].items() if k != "id"}
    return lines


def run(uri: Path, fixture: Path) -> int:
    return main(["--table", str(uri), "--app-id", APP, "--source", f"fixture:{fixture}"])


def test_drop_breaker_stops_ingest_with_exit_two(tmp_path: Path) -> None:
    uri = tmp_path / "wikimedia"
    assert run(uri, write_lines(tmp_path / "bad.jsonl", without_ids(11))) == 2
    snap = local_table(uri).snapshot()
    assert (dict(snap.files), dict(snap.txns)) == ({}, {})


def test_ten_percent_drops_still_commit(tmp_path: Path) -> None:
    uri = tmp_path / "wikimedia"
    assert run(uri, write_lines(tmp_path / "ten.jsonl", without_ids(10))) == 0
    table = local_table(uri)
    assert table.scan().num_rows == 90
    assert json.loads(table.snapshot().txns[APP].cursor or "") == {
        "id": LINES[99]["_cursor"],
        "n": 100,
        "dup": 0,
        "drop": 10,
    }


def test_a_schema_change_stops_ingest_with_exit_two(tmp_path: Path) -> None:
    uri = tmp_path / "wikimedia"
    assert run(uri, write_lines(tmp_path / "first.jsonl", LINES[:10])) == 0
    local_table(uri).add_column("extra", pa.string())
    before = local_table(uri).snapshot().version
    assert run(uri, write_lines(tmp_path / "next.jsonl", LINES[10:20])) == 2
    assert local_table(uri).snapshot().version == before


@pytest.mark.parametrize(("column", "new_name"), [("meta", "m"), ("meta.dt", "event_dt"), ("meta.id", "eid")])
def test_a_renamed_probe_column_stops_ingest_with_exit_two(
    tmp_path: Path, column: str, new_name: str
) -> None:
    uri = tmp_path / "wikimedia"
    assert run(uri, write_lines(tmp_path / "first.jsonl", LINES[:10])) == 0
    local_table(uri).rename_column(column, new_name)
    before = local_table(uri).snapshot().version
    assert run(uri, write_lines(tmp_path / "next.jsonl", LINES[10:20])) == 2
    assert local_table(uri).snapshot().version == before


def test_the_fixture_source_resumes_at_the_first_line_at_or_after_the_cursor_minus_the_lookback() -> None:
    assert list(FixtureSource(FIXTURE_PATH, 1000).events(None)) == fixture_events(LINES)
    threshold = cursor_ms(LINES[99]["_cursor"]) - 1000
    first = next(i for i, line in enumerate(LINES) if dt_ms(line["meta"]["dt"]) >= threshold)
    assert first < 99
    assert list(FixtureSource(FIXTURE_PATH, 1000).events(LINES[99]["_cursor"])) == fixture_events(
        LINES[first:]
    )
    past = max(dt_ms(line["meta"]["dt"]) for line in LINES) + 1
    assert list(FixtureSource(FIXTURE_PATH, 0).events(sse_id(past))) == []
