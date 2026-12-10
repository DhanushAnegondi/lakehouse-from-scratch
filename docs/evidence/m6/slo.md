# M6 spec SLOs

Source: `bench/results.json` (full run on a01b460, tree clean) and `bench.txt`; chaos from `chaos.txt` (05114d6).
Hardware: 8-core AMD EPYC, 15.6 GiB, ext4; S3 = MinIO in local Docker (`pgsty/minio`), **not AWS S3**. Baseline load ~6 from a
remote-desktop streamer outside the project.

| Spec target | Measured | Verdict |
|---|---|---|
| Uncontended commit p99 < 300 ms on S3 | MinIO p99 24.4 ms (median 15.5, n=500); commit put alone 4.9 ms median | pass (MinIO, not AWS) |
| Snapshot load at 10k commits < 2 s with checkpoint | MinIO 177 ms (54 GETs); LocalStore 61 ms. Without a checkpoint: 21.3 s / 0.73 s (10,003 GETs) | pass |
| 0 lost or duplicated commits, 16 concurrent writers | `make chaos` 35 passed (16 x 500 race, 29 fault scenarios, O1-O8 oracle) | pass |
| Blind append retry success 100% within 5 attempts | 100% committed at every W. Max attempts: W=1: 1, W=2: 3, W=4: 5, W=8: 7, W=16: 11 | **miss at W >= 8** (D-035) |
| Checkpoint vs full replay mismatch 0 in every CI run | `make equivalence` + chaos oracle O8 | pass locally; the CI job is defined but has not run on GitHub (E-005) |

The W >= 8 miss is a saturated closed loop (no think time). A per-version put-if-absent log grants one winner per version with no
queue, so the tail is structural: a backoff sweep (`retry-sweep.txt`) lowers the mean, not the max. Fix: fewer writers per table
or group commit (stretch), never a looser target.

Checkpoint cost at 10k commits on MinIO: 234 ms with a prior checkpoint 50 commits below the head (about 15 commits), 20.7 s with
none (all cold load). Checkpoints stay in the maintain job (D-036).
