# 01. Log and replay (M1 design gate)

Status: approved (reviews folded in, 2026-12-09). Author: `data-architect` (T10). Reviews, both folded in:
[data-reviewer](../evidence/m1/review-design-opus.md), [Neon](../evidence/m1/review-design-neon.md). Cards: **P** ([protocol](../sources/delta-protocol-log.md)),
**C** ([concurrency](../sources/delta-concurrency-control.md)), **T** ([timestamps](../sources/delta-timestamps-time-travel.md)),
**S3** ([conditional writes](../sources/s3-conditional-writes.md)).

M1 covers create, append, reading any version, and history, with one writer at a time. Later milestones own conflict retry (M2),
checkpoints and `as_of` (M3), stats and schema evolution (M4), and vacuum (M6). Each plugs in at a named point (section 6).
**Later milestones only add defaulted parameters and defaulted fields**; no M1 call site breaks.

**Delivery guarantee.** M1 `append` without a `Txn` is **at-least-once**: if the process dies after its commit lands, a retry
commits the batch again (crash table, section 6). Exactly-once arrives in T23 with `append(data, txn=Txn(...))`.

## 1. Grain and keys

| Object | Grain | Key | Mutability |
|---|---|---|---|
| Commit file | One atomic set of actions applied on top of v-1 (P) | version | Written once and never overwritten (P: "Writers MUST never overwrite an existing log entry") |
| Data file | The rows of one append | `data/<uuid4 hex>.parquet` | Immutable. Live only while an `Add` names it |
| Snapshot | Table state at one version | version | An immutable value derived by replay |

## 2. Data shapes

These are `@dataclass(frozen=True, slots=True)` in `actions.py`. `Snapshot` lives in `replay.py`.

```python
Version = NewType("Version", int)          # table version. Txn.version is NOT a Version (it is the job's batch counter)
Clock = Callable[[], int]                  # ms since epoch, always injected
Primitive = Literal["string", "int64", "bool"]   # closed: exactly the fixture's leaf types

class Field:      id: int; name: str; type: Primitive | tuple[Field, ...]; nullable: bool   # a tuple is a struct
class Add:        path: str; size: int; stats: str | None = None
class Remove:     path: str
class Metadata:   table_id: str; schema: tuple[Field, ...]; next_field_id: int
class Protocol:   min_reader_version: int; min_writer_version: int
class Txn:        app_id: str; version: int; cursor: str | None = None
class Unknown:    tag: str                 # produced by decode only; never encoded
class CommitInfo: timestamp_ms: int; operation: str; commit_id: str
Action = Add | Remove | Metadata | Protocol | Txn

class Commit:     info: CommitInfo; actions: tuple[Action | Unknown, ...]
class Snapshot:   version: Version; timestamp_ms: int; metadata: Metadata; protocol: Protocol
                  files: Mapping[str, Add]; txns: Mapping[str, Txn]; tombstones: Mapping[str, int]   # path -> removal ms
```

| Field | Decision | Why |
|---|---|---|
| `Add.path` | Relative to the table root | The table can move, and the layout stays inside `log.py` |
| `Add.stats` | Opaque JSON text, `None` until M4 | `stats.py` owns the stats format (one decision, one module). Delta also stores stats as a JSON string |
| `Remove` | Path only | The removing commit's `CommitInfo.timestamp_ms` is the tombstone time. Two copies of a time can disagree |
| `Metadata.schema` | `Field` tree, ids on every field (nested too), `next_field_id` above all of them | Dataclass equality is the JSON form, so a changed id is a different schema. `pa.Schema ==` ignores field metadata (verified: a schema with ids `==` one without). M4 evolves by id |
| `Txn` | `version` = the job's own monotonic batch counter. `cursor` = SSE `Last-Event-ID` | `meta.offset` goes backward in the fixture (row 144: 6652847045 -> 2230017768); keyed on it, a job would skip new data. The cursor lands in the same commit as the batch, so resume point and data are atomic |
| `CommitInfo.operation` | Free-form `str` (`"create"`, `"append"`; later `"delete"`, `"compact"`) | Nothing branches on it; a `Literal` would force a type change per milestone |
| `CommitInfo.timestamp_ms` | `max(clock(), previous + 1)` | The in-commit timestamp rule (T), invariant 8 |
| `CommitInfo.commit_id` | uuid4 hex | Lets `commit()` tell its own landed PUT from a rival's (section 6) |
| Left out | `data_change` (M2, default `True`), `partition_values` (section 4), `modification_time` (nothing reads it), `num_records` (stats, M4) | Subtract before you add. A field with a decode default can be added later with no version bump |

Constructors raise `ValueError` on an invalid value, so an invalid object cannot exist in memory: `Field` with a type outside
`Primitive`; `Metadata` with a duplicate id, an id `>= next_field_id`, or a duplicate name in one struct; `Commit` with one path
in two actions (P: "A file cannot be in both add and remove sets"; lakelog also rejects add+add), more than one `Metadata` or
`Protocol`, or more than one `Txn` per `app_id`.

**Schema conversion** (`actions.py`): `schema_from_arrow(s: pa.Schema) -> tuple[Field, ...]` numbers every field depth-first,
parent before children, from 1, and raises `ValueError` for a type outside the closed set. `schema_to_arrow(fields) -> pa.Schema`
sets `PARQUET:field_id` on every field. `pq.write_table` of data cast to it writes nested ids to the footer (verified: `meta.offset`
reads back with id 4).

### Wire format (one commit file)

UTF-8, one JSON object per line, each newline-terminated. `commit_info` comes first (T), then the actions in staged order, each
under its tag. Keys are the Python field names (snake_case, knowingly not Delta-compatible, D-021); `None` fields are left out.
`json.dumps(sort_keys=True, separators=(",", ":"))` makes equal commits equal bytes.

```
{"commit_info":{"commit_id":"9b1f…","operation":"append","timestamp_ms":1796843331012}}
{"add":{"path":"data/4c2e….parquet","size":5982}}
{"remove":{"path":"data/0a7d….parquet"}}
{"txn":{"app_id":"ingest-wikimedia","cursor":"[{\"topic\":\"eqiad.mediawiki.recentchange\",…}]","version":42}}
{"protocol":{"min_reader_version":1,"min_writer_version":1}}
{"metadata":{"next_field_id":23,"schema":{"fields":[{"id":1,"name":"meta","nullable":true,"type":{"struct":[{"id":2,"name":"id","nullable":true,"type":"string"},…]}},…]},"table_id":"e3c1…"}}
```

- **Schema on the wire (D-015, revised):** `{"fields":[{"id":int,"name":str,"type":str|{"struct":[...]},"nullable":bool}]}`,
  type strings from the closed set `string`, `int64`, `bool`. `cat` reads it. Prototype on the fixture schema: 1,273 B vs
  3,160 B for base64 Arrow IPC, exact round trip with `check_metadata=True`; decode 91 vs 29 us, paid once per `Metadata`.
- **`decode_commit(bytes) -> Commit` is the parse boundary.** Bad JSON on any line: `CorruptTable`. Then it decodes the
  `protocol` line first and raises `UnsupportedProtocol` if `min_reader_version > 1`, before any other action is decoded. Then
  `CorruptTable` for a missing or non-first `commit_info`, an unknown type string, or a `ValueError` from a constructor. An
  unknown action tag becomes `Unknown(tag)` and replay decides (section 5). Unknown fields inside a known action are ignored.
- **Versioning rule.** An optional new field with a decode default bumps nothing. A new action tag, a new type string, or a
  changed meaning bumps `min_reader_version`. A new obligation on writers bumps `min_writer_version`.

## 3. ObjectStore

```python
class ObjectInfo:  key: str; mtime_ms: int                       # mtime from storage (S3 LastModified, os.stat), never a writer clock

class ObjectStore(Protocol):
    def get(self, key: str) -> bytes: ...                        # NotFound
    def put(self, key: str, data: bytes) -> None: ...            # overwrite; durable on return; readers see old or new, never part
    def put_if_absent(self, key: str, data: bytes) -> None: ...  # VersionExists whenever the key exists, equal bytes included
    def list(self, prefix: str) -> list[ObjectInfo]: ...         # every key starting with prefix, sorted by key; none -> []
    def delete(self, key: str) -> None: ...                      # idempotent: a missing key is not an error (as S3)
```

Keys are `/`-separated and relative, with no leading `/` and no `..` segment; a bad key raises `ValueError` (`LocalStore` is a
trust boundary for path traversal). All three adapters raise the same errors and order the same way (LSP); one contract test
suite runs against each. `put_if_absent` is atomic and durable on return everywhere.

| Adapter | get, list, delete | put | put_if_absent |
|---|---|---|---|
| `MemoryStore(clock=wall_ms)` | A dict of `(bytes, mtime_ms)` under one `threading.Lock`. `clock` is the store's own (storage time), so M6 tests can age objects | Assign under the lock | Check and assign under the same lock |
| `LocalStore(root)` | Read the file (`FileNotFoundError` -> `NotFound`). `list` walks the deepest directory in the prefix, hides `.lakelog-tmp/`, `mtime_ms = st_mtime_ns // 10**6`, a missing directory gives `[]` | Temp file `<root>/.lakelog-tmp/<uuid4 hex>`, fsync it, `os.replace`, fsync the parent directory | Same temp file and fsync, `os.link(temp, final)` (`EEXIST` -> `VersionExists`), fsync the parent directory. Both writes unlink the temp in `try/finally` |
| `S3Store(client, bucket, prefix)` (T20; D-018 revised) | `get_object` (`NoSuchKey` -> `NotFound`), the `list_objects_v2` paginator (`LastModified` -> ms), `delete_object` | `put_object` | `put_object(IfNoneMatch="*")`. **412: always `VersionExists`**, even when it was our own earlier attempt (botocore retries timeouts); `commit()` resolves that case. **409 ConditionalRequestConflict:** retry the same PUT up to 3 times with jittered backoff (S3: "On a 409 failure you should retry the upload"), then re-raise |

**Why `os.link` (D-014).** `link(2)` creates the name atomically and fails with `EEXIST` if it exists; the content is complete
and fsynced before the name exists, so a reader sees a whole commit or nothing. Prototype (`prototypes/link_race.py`, ext4, 4 MB):
16 threads x 200 rounds and 16 processes x 30 rounds, exactly one winner every round, 0 torn reads, 0 temp files left. Rejected:
`O_EXCL` then write (partial file visible; a crash leaves a torn commit owning the version); `os.replace` (overwrites: a lost
commit); `renameat2` (not in `os`). Limits: local POSIX, no NFS, temp directory under `root`. S3 commits are single PUTs.

| Error (`errors.py`, base `LakelogError`) | Raised by | Caller action |
|---|---|---|
| `NotFound` | `get`; `Table.open` with an empty log; `snapshot(v)` past the latest | Caller bug or missing table |
| `VersionExists` | `put_if_absent`; `create` on an existing table; `commit()` when a rival's commit holds the version | M1: surface it. M2: conflict check and retry |
| `CorruptTable` | `decode_commit`, `replay` | Stop. An operator follows the runbook |
| `UnsupportedProtocol` | `decode_commit`, `replay` (reader version > 1); `commit()` (writer version > 1) | Upgrade lakelog |
| `SchemaMismatch` | `append` | Caller fixes the data |
| `ValueError` (builtin) | Bad key; invalid action; writer rules; `create` with an unsupported type | Caller bug |

## 4. Layout

```
<table>/_log/00000000000000000000.json     commit v, zero-padded to 20 digits: listing order = version order (P)
<table>/_log/_last_checkpoint               M3
<table>/_log/<v:020d>.checkpoint.parquet    M3
<table>/data/<uuid4 hex>.parquet            data files, flat
<root>/.lakelog-tmp/<uuid4 hex>             LocalStore temp files, hidden from list
```

`log.py` is the only module that builds these keys. **No partition directories (D-019):** `wiki` is skewed (commonswiki is 196 of
300 events), so up to 17 mostly tiny files per batch; M4 stats prune instead. On S3 503 SlowDown (T62): hash-prefix data keys.

## 5. Replay

`replay(commits: Iterable[tuple[Version, Commit]]) -> Snapshot` is pure: no I/O, no clock, no globals.

| Action | Fold rule | P (Reconciliation) |
|---|---|---|
| `Protocol` | Replace, then the protocol gate (below) | "The latest `protocol` action seen wins" |
| `Metadata` | Replace | "Subsequent `metaData` actions completely overwrite the current metadata" |
| `Txn` | `txns[app_id] = txn` (the latest commit wins, not the max; the cursor comes with it) | Latest version per appId wins |
| `Add` | `files[path] = add`; `tombstones.pop(path)` | Keep the newest reference per logical file |
| `Remove` | If `path` is live: drop it from `files`, `tombstones[path] = commit timestamp_ms`. Otherwise a **no-op**: no tombstone, an existing one unchanged | A remove is never an error |
| `Unknown` | `CorruptTable` (the gate already passed, so this is a v1 log, and v1 has no such tag) | |
| `CommitInfo` | Sets `version` and `timestamp_ms` | `commitInfo` counts only at the snapshot version |

- **Checks.** `CorruptTable` when the input is empty, the first version is not 0, a version is not previous + 1 (gap or
  duplicate), version 0 lacks `Protocol` or `Metadata`, or a `timestamp_ms` is not strictly greater than the previous one.
  **D-009 addendum:** one writer with a future-dated clock pins every later stamp to previous + 1 ms until wall time catches up,
  so `as_of=t` inside that window resolves to the last version before the skew (M3 test).
- **Protocol gate.** Each commit's `Protocol` is folded before its other actions. If `min_reader_version > 1`, replay raises
  `UnsupportedProtocol` at once, before an `Unknown` in that commit and before later commits are decoded (`load_snapshot` feeds
  a lazy generator). So `snapshot(v)` below the bump still works, and a newer log never reports as corrupt.
- **Invariants 1 and 4.** The result depends only on the commits in version order (a commit holds at most one action per path,
  so action order inside it cannot matter). The mappings are built fresh per call and wrapped in `MappingProxyType`.
- **Non-live `Remove`: no-op in replay, `ValueError` in `commit()` (D-016)**, as is an `Add` of a live path. A reader must load
  any log a writer could produce. M2 turns the concurrent form into a delete-delete conflict (C).

**Read path** (`log.load_snapshot(store, root, version=None)`): `store.list(f"{root}/_log/")`; keep keys whose name matches
`^\d{20}\.json$` as sorted versions and ignore the rest. No versions, or a request past the max, raises `NotFound`. Lazily GET
and decode versions `<=` the request, in order, into `replay`. The gap check is in `replay`, so a gap above the requested version
does not block time travel below it. M1 cost: 1 LIST per 1,000 keys plus 1 GET per version, O(n); M3 cuts it to checkpoint + tail.

## 6. M1 API and the commit seam

```python
class Table:                                               # table.py
    @classmethod
    def create(cls, store: ObjectStore, path: str, schema: pa.Schema, *, clock: Clock = wall_ms) -> Table: ...
    @classmethod
    def open(cls, store: ObjectStore, path: str, *, clock: Clock = wall_ms) -> Table: ...
    def append(self, data: pa.Table) -> Version: ...
    def scan(self, version: Version | None = None) -> pa.Table: ...
    def snapshot(self, version: Version | None = None) -> Snapshot: ...
    def history(self) -> list[tuple[Version, CommitInfo]]: ...      # newest first

class Transaction: read: Snapshot | None; actions: tuple[Action, ...]; operation: str      # commit.py; None = create
def commit(store: ObjectStore, root: str, txn: Transaction, clock: Clock) -> Version: ...
```

| Call | Behaviour |
|---|---|
| `create` | `schema_from_arrow` numbers every field (fixture: `meta`=1, `meta.id`..`meta.partition`=2..5, `id`=6, ..., `_cursor`=22; `next_field_id`=23). Commits v0: `CommitInfo("create")`, `Protocol(1, 1)`, `Metadata(uuid4, fields, next_field_id)`. Existing table: `VersionExists` |
| `open` | Lists the log; an empty log raises `NotFound`. Nothing is cached: every call reads the latest version |
| `append` | Loads the latest snapshot. `data.schema == schema_to_arrow(meta.schema)` (Arrow `==` ignores ids, so callers need none), else `SchemaMismatch`. With rows: cast to the table's Arrow schema (ids carried), `put` one Parquet file, commit one `Add`. With 0 rows: no file, a commit with no `Add`. Returns the new version |
| `scan` | Reads every `Add` in `snapshot(v)` and concatenates. An empty snapshot returns an empty table of the schema. Row order is unspecified |
| `history` | Every commit's `CommitInfo`, newest first |
| `commit` (M1 body) | (1) `read.protocol.min_writer_version > 1` -> `UnsupportedProtocol`. (2) Writer rules (section 5). (3) Version = 0 if `read is None`, else `read.version + 1`; timestamp = `max(clock(), read.timestamp_ms + 1)`. (4) `log.write_commit` (`put_if_absent`). (5) On `VersionExists`: GET and decode that version; if its `commit_id` is ours, our own retried PUT landed, so return the version. Otherwise re-raise `VersionExists` |

**Crash table** (`append`; `commit_id` is fresh per call, so a restarted process cannot recognise its old commit):

| Crash point | Visible state | Recovery |
|---|---|---|
| During the data `put` | Log unchanged. Local: a hidden temp file. S3: nothing (single PUT) | Retry `append`. M6 sweeps temp files |
| After the data `put`, before `put_if_absent` | Orphan `data/<uuid>.parquet`; log unchanged | Retry `append` (new file). M6 vacuum deletes orphans older than retention by `mtime_ms` |
| `put_if_absent` landed, response lost, process alive (S3 timeout, botocore retry) | Commit v visible; the retry gets 412 | `commit()` step 5 matches `commit_id` and returns v. No duplicate |
| Local: after `link`, before the parent fsync, then power loss | v may or may not survive | Never acknowledged; caller retries. If v survived, as the next row |
| `put_if_absent` landed, process dies before `append` returns | Commit v visible; caller never saw it | M1: a retry commits the batch again (at-least-once). T23: the job reads `snapshot().txns[app_id]` and skips batches `<= version` |
| `create`: v0 landed, process dies before return | Table exists | Re-running `create` raises `VersionExists`; the caller uses `open` |

| Later | Plug-in point (defaulted parameters and fields only) |
|---|---|
| M2 | **Only the body of `commit()`:** on a `VersionExists` that is not ours, read the winners (`read.version+1 .. latest`) via `log.py` and check them against the `Transaction`, which gains `read_files: frozenset[str] = frozenset()`, `read_predicate: Predicate \| None = None`, `isolation = "write_serializable"` (the read version is `read.version`, not a second field). A blind append has an empty read set, yet still conflicts with a winner that changes `Metadata` or `Protocol` or carries a `Txn` for the same `app_id`. Reload the latest snapshot as `read`, recompute the timestamp, retry with bounded jittered backoff. `create` is never retried. `data_change=True` on Add and Remove. `S3Store` (T20) |
| T23 | `append(data, txn: Txn \| None = None)`: exactly-once ingest |
| M3 | `replay(commits, base: Snapshot \| None = None)`; `load_snapshot` reads `_last_checkpoint` first; `list(prefix, start_after="")`; checkpoints carry `tombstones`; `scan(as_of=)` under D-009 |
| M4 | `stats.py` fills `Add.stats`; `scan(filter=)`; schema evolution writes a new `Metadata` with ids from `next_field_id` |
| M6 | Vacuum: tombstones, orphans and `.lakelog-tmp` files older than retention, aged by `ObjectInfo.mtime_ms` |

## 7. Modules and dependencies

| Module | Responsibility |
|---|---|
| `errors.py` | The exception classes and nothing else |
| `store.py` | `ObjectInfo`, `ObjectStore` and its 3 adapters. The only code that does storage I/O |
| `actions.py` | The action types, `Field`, `Commit`, `schema_from_arrow`/`schema_to_arrow`, `encode_commit`/`decode_commit` (the wire format) |
| `replay.py` | `Snapshot` and the pure fold, including the protocol gate |
| `log.py` | Layout keys, version listing and parsing, `read_commits`, `load_snapshot`, `write_commit` |
| `commit.py` | `Transaction` and `commit()`: version choice, timestamps, writer rules, own-commit resolution. The M2 conflict loop goes here |
| `table.py` | `Table`: Parquet I/O and the public API |

Arrows (no cycles): `store -> errors`, `actions -> errors`, `replay -> actions, errors`, `log -> store, actions, replay, errors`,
`commit -> log, actions, replay, errors`, `table -> commit, log, store, actions, replay, errors`. Changes from the PLAN table
(D-020): `snapshot.py` merges into `replay.py` (it fails the deletion test); `log.py` and `errors.py` are added.

## 8. ADR-001: JSON commit per version plus Parquet checkpoints, not a manifest tree

**Context.** The metadata layout is a one-way door once tables exist (D-002). The workload is micro-batch ingest at about 1
commit per batch with 1 file each. Costs are at **10k commits and 10k live files** (worst case, before compaction); an `add`
line is about 600 B with M4 stats, a commit about 0.75 KB. **All figures are estimates**; T31 and T62 measure them.

| Per 10k-commit table | A: JSON log + Parquet checkpoint every 10 commits (Delta) | B: metadata.json -> manifest list -> manifests (Iceberg) |
|---|---|---|
| Requests per commit | 2: data PUT and a conditional commit PUT. Plus 2 PUTs every 10th commit (checkpoint and pointer), so about 2.2 | 4: data, manifest, manifest list, and a conditional `metadata.json`. Plus periodic manifest merges |
| Metadata bytes written per commit | 0.75 KB, plus a ~1.5 MB checkpoint every 10 commits, so about **150 KB** amortized | Manifest ~5 KB, plus manifest list ~15 KB, plus `metadata.json` (20 KB with snapshots expired to 100, **1.5 MB unexpired**). About **40 KB** to 1.5 MB |
| Requests per snapshot load | GET pointer, GET checkpoint, LIST tail, GET at most 9 commits: about **12** | GET metadata, GET manifest list, GET ~100 manifests (parallel): about **102** |
| M1 without checkpoints | 10 LISTs plus 10k GETs, 7.5 MB. Accepted for M1 only | n/a |

**Pick: A (D-013).** A commit is one small object claimed with one put-if-absent on one key: no catalog, no pointer swap. B also
needs an atomic swap of `metadata.json`, the same primitive with three more writes in front. A needs fewer requests per commit and
per snapshot load at this scale, and `cat` reads a whole commit, schema included (D-002, D-015). **What A gives up:** each
checkpoint rewrites every live file, O(live files) per K commits, and it has no manifest-level pruning for filtered reads.

**Scale-out inside A:** M3 checkpoints and `start_after`; M5 compaction; tune K, then multi-part checkpoints; past ~1M live
files, V2-style sidecar checkpoints (a `min_reader_version` bump).

**Reverse trigger:** snapshot load at 10k commits over 2 s after M3 (T31), or a checkpoint write over 25% of commit latency in
T62. **Reversible:** no; replaying the log into manifests is the migration. **Status:** accepted with this design.

## 9. Test plan for T11

**Stateful model** (Hypothesis `RuleBasedStateMachine`, 1,000 examples, matching the T12 done-when). The model holds
`files: dict[str, Add]`, `tombstones: dict[str, int]`, the current `Metadata` and `Protocol`, `txns: dict[str, Txn]`, the commits,
and a model state per version. Rules build `Commit`s and the system under test is `replay`. A second, smaller machine drives
`Table` over `MemoryStore`, because M1's `Table` only appends.

| Rule | Commit | Model update |
|---|---|---|
| `append(n in 0..3)` | n `Add`s with fresh or tombstoned paths | `files.update`; pop those tombstones |
| `remove(paths)` | `Remove` for 1..k paths, live or never added | Live ones: pop, tombstone at this commit's time. Others: nothing |
| `rewrite` | Remove k live paths and add 1 (compaction shape) | Both |
| `set_metadata` | New `Metadata`: append a nullable column with id `next_field_id`, bump it | Replace |
| `txn(app in {a, b}, v, cursor)` | `Txn`, `v` drawn freely (may go down) | `txns[app] = txn` |

| Property | Asserted as |
|---|---|
| Replay equals the model | `files`, `tombstones`, `txns`, `version == len - 1`, `timestamp_ms` of the last commit, `metadata ==` (ids count) |
| Time travel | `replay(commits[:v+1])` equals the model state at v, for a drawn v |
| Determinism and order (invariant 1) | Replaying twice gives equal snapshots. Shuffling the actions inside each commit gives an equal snapshot |
| Wire round-trip | `decode_commit(encode_commit(c)) == c` for every generated commit, and the encoding is byte-stable |
| `Table` machine (invariants 4, 8) | `snapshot(v)` taken early equals `snapshot(v)` after more appends. With a clock that repeats and goes backwards, `timestamp_ms` strictly increases. `scan(v)` sorted rows equal the rows appended up to v |

**Store contract (A, D, F)**: one suite, identical assertions, parametrized over `MemoryStore`, `LocalStore` and `S3Store`
(MinIO, `integration` marker; the S3 case is written now and skipped until T20 builds `S3Store`). Missing `get` raises
`NotFound`. A second `put_if_absent` raises `VersionExists` and keeps the first bytes, **including when the bytes are identical**.
`delete` of a missing key is fine. `list` returns `ObjectInfo` sorted by key, `[]` for a missing prefix, never a `.lakelog-tmp`
entry. 16 threads race one key and exactly one wins. Local: `.lakelog-tmp` is empty after a lost race. After an `append` by a
`Table` whose clock reads year 2100, every listed `mtime_ms` is within 60 s of the test's wall clock.

**Hand-derived example tests** (expectations written by hand, never copied from output):

| Case | Expected |
|---|---|
| Empty table | After `create`: `version == 0`, `files == {}`, `scan()` has 0 rows, `history()` has 1 entry with `operation == "create"` |
| Append, append, then remove `a` | v1 `{a}`, v2 `{a, b}`, v3 `{b}`. `snapshot(1)` still gives `{a}` |
| Own PUT landed (A) | Store wrapper writes the commit then raises `VersionExists` (lost response plus retry): `append` returns v, the log holds one commit at v |
| Rival won (A) | Wrapper claims `latest + 1` with another `commit_id` first: `append` raises `VersionExists`, the log is unchanged |
| Field ids (B) | `create` from the fixture schema: `meta`=1, `meta.offset`=4, `length.new`=15, `_cursor`=22, `next_field_id`=23. After an append, the Parquet footer's `meta.offset` has `PARQUET:field_id` 4. Wire round-trip keeps every id |
| Schema equality (B) | The same `Metadata` with `revision.old` id 17 changed to 99 is `!=`. Golden file with type `"float64"`: `CorruptTable`. `create` with a `pa.float64()` column: `ValueError` |
| Reader gate (C) | Log: v0 `Protocol(1,1)`; v1 `Protocol(2,2)`, a `Metadata` with type `"date32"`, tag `"domain_metadata"`. `snapshot()`: `UnsupportedProtocol`; `snapshot(0)` works. The same tag under `Protocol(1,1)`: `CorruptTable` |
| Writer gate (C) | v1 `Protocol(1,2)`: `snapshot()` works; `append` raises `UnsupportedProtocol`, the log is unchanged |
| Txn (E) | v1 `Txn(a, 5, "c5")`, v2 `Txn(a, 3, "c3")`: `txns["a"] == Txn(a, 3, "c3")` (latest, not max). A cursor holding the fixture's `_cursor` string round-trips; `cursor=None` is absent on the wire |
| Tombstones (H) | Add `a` (v1), remove `a` at v2: `tombstones == {a: ts(v2)}`. Re-add `a` (v3): `{}`. Remove never-added `x`: no tombstone, `files` unchanged, no error; the same `Remove` through `commit()`: `ValueError` |
| Timestamps (I) | Hand-written log with `ts(v1) == ts(v0)`: `CorruptTable`. With `ts(v2) < ts(v1)`: `CorruptTable` |
| Gap in the log (versions 0, 1, 3) | `snapshot()` raises `CorruptTable`. `snapshot(1)` works. A log that starts at 1, or a v0 without `Metadata`: `CorruptTable` |
| Two actions for one path in one commit (add+remove, add+add); two `Metadata` | `ValueError` in memory; `CorruptTable` when decoded |
| Foreign keys in `_log/` (`_last_checkpoint`, `x.json.tmp`); `create` twice | Ignored; the second raises `VersionExists` |
| Golden wire file; wrong schema on append | Decodes to the expected `Commit`, an unknown field inside a known action ignored; `SchemaMismatch` and no new version |

**Mutation check:** make the `Remove` fold a no-op. The model property must fail. Save the output with the RED run.
