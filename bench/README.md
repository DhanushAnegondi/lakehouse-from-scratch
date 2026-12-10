# bench

`make bench` runs `bench/run.py` (stdlib + lakelog + pyarrow) on LocalStore and MinIO (`make up` first) and writes
`bench/results.json`. Run it on a quiet machine: `loadavg_at_start` in the file shows whether it was.
`--quick` is a smoke run (tiny N, local only, writes git-ignored `bench/results-quick.json`); add
`--stores local,s3` to smoke MinIO. Quick numbers are never final.

## What each benchmark measures

1. **commit_latency**: one writer, N=500 blind appends of 10 rows (`Table.append`), 20 warmup appends dropped.
   Spec: p99 < 300 ms on S3. Explained by `within_append_commit_call` (lakelog's own `commit()` time),
   `put_commit_alone` (`write_commit` of an equal-size commit) and `put_data_file_alone` (the parquet `put`).
   `max_attempts_seen` must be 1, or the writer was not uncontended.
2. **snapshot_load**: a 10,000-commit log of synthetic one-add commits written through `write_commit`.
   Cold `load_snapshot` latest, median of 7 runs with a checkpoint 50 commits below the head, median of 3 runs
   with no checkpoint (full replay). Spec: < 2 s with checkpoint. `gets_per_load` shows the work done.
3. **conflict_rate**: W in {1,2,4,8,16} threads, one `Table` handle each, 50 appends each, MinIO only.
   Attempts come from `record["attempts"]` in lakelog's `lakelog.commit` INFO log record, read by a logging
   handler (`Table` does not return it). `conflict_rate` = (attempts - commits) / attempts, i.e. lost
   `put_if_absent` claims over attempts. Spec: every blind append succeeds within 5 attempts
   (`within_5_attempts`, `attempts_max`). Python threads share a GIL, so high W partly measures the client.
4. **checkpoint_cost**: `Table.checkpoint()` at 1k and 10k commits, 5 runs (checkpoint deleted between runs).
   Split into the cold load it performs and the encode+put (from lakelog's checkpoint log record). No spec
   target; it revisits D-028/D-032 (hook cost 19-25% on MinIO).

## Reading results.json

- `meta`: hardware (/proc), OS, Python, lakelog git SHA (`lakelog_tree_dirty` = uncommitted changes in `src`),
  stores, seed.
- `method`: timer (`time.perf_counter_ns`), parameters (N, warmup, repeats), percentile rule (nearest-rank).
- `results.<benchmark>.<store>`: summaries in ms (`n, min, p50, p95, p99, max, mean, stdev`), data sizes,
  `target` next to `result` (`pass`, `fail`, or `n/a` where the target does not apply to that store).
