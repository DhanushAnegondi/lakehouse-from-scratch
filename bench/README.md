# bench

`make bench` runs `bench/run.py` (stdlib + lakelog + pyarrow) on LocalStore and MinIO (`make up` first) and writes
`bench/results.json`. Run it on a quiet machine: `loadavg_at_start` in the file shows whether it was.
`--quick` is a smoke run (tiny N, local only, writes git-ignored `bench/results-quick.json`); add
`--stores local,s3` to smoke MinIO. Quick numbers are never final.

## What each benchmark measures

1. **commit_latency**: one writer, N=500 blind appends of 10 rows (`Table.append`), 20 warmup appends dropped.
   Spec: p99 < 300 ms on S3. Explained by `within_append_commit_call` (lakelog's own `commit()` time),
   `put_commit_alone` (`write_commit` of a copy of the last real commit, so the same size as `commit_json_bytes`,
   which is the length of that committed JSON read back from the store) and `put_data_file_alone` (the parquet `put`).
   `max_attempts_seen` must be 1, or the writer was not uncontended.
2. **snapshot_load**: a 10,000-commit log of synthetic commits written through `write_commit`. Each commit adds
   one file named by 32 hex characters (md5 of the version) with a `stats` JSON of the same shape as
   `file_stats` (num_records, null_count, min, max for the two columns); every 100th commit also removes the
   file added 50 versions earlier and every 7th carries a `Txn("bench", v, "cursor-v")`, as in
   `tests/checkpoints.py`. No data files exist: only `_log/` is read. Size declared per add is 1024 bytes.
   Cold `load_snapshot` latest, median of 7 runs with a checkpoint 50 commits below the head, median of 3 runs
   with no checkpoint (full replay). Spec: < 2 s with checkpoint. `gets_per_load` shows the work done. With `--quick` (300 commits) `result` is `n/a`: the SLO is stated for 10k.
3. **conflict_rate**: W in {1,2,4,8,16} threads, one `Table` handle each, 50 appends each, MinIO only.
   Attempts come from `record["attempts"]` in lakelog's `lakelog.commit` INFO log record, read by a logging
   handler (`Table` does not return it). `conflict_rate` = (attempts - commits) / attempts, i.e. lost
   `put_if_absent` claims over attempts. Spec: every blind append succeeds within 5 attempts
   (`within_5_attempts`, `attempts_max`). Python threads share a GIL, so high W partly measures the client.
4. **checkpoint_cost**: `Table.checkpoint()` at 1k and 10k commits, 5 runs (the new checkpoint is deleted
   between runs). Two cases: `no_prior_checkpoint_worst_case` (replay from v0 every run) and
   `prior_checkpoint_commits_below_head` (a checkpoint 50 commits below the head, the steady state; the
   pointer is put back to it after each run). Parts come from the same call: `of_which_encode_and_put` is
   lakelog's checkpoint log record, `of_which_load_and_verify` is the rest of that call, so they sum to
   `checkpoint_total`. No spec target; it revisits D-028/D-032 (hook cost 19-25% on MinIO).

## Reading results.json

- `meta`: hardware (/proc), `loadavg_at_start` and `loadavg_at_end`, OS, Python, pyarrow, boto3 and botocore
  versions, lakelog git SHA (`lakelog_tree_dirty` = uncommitted changes in `src` or `bench`), stores, seed,
  `started_utc` and `finished_utc`, `local_store_fs` (filesystem type of the LocalStore directory), and
  `s3_backend` (MinIO in local Docker with its image from `docker-compose.yml`, not AWS S3).
- `method`: timer (`time.perf_counter_ns`), parameters (N, warmup, repeats), `retry_policy` (max_attempts,
  base_ms, cap_ms), percentile rule (median is `statistics.median`; p95 and p99 nearest-rank, omitted when
  fewer than 20 samples).
- `results.<benchmark>.<store>`: summaries in ms (`n, min, median, p95, p99, max, mean, stdev`), data sizes,
  `target` next to `result` (`pass`, `fail`, or `n/a` where the target does not apply to that store).
