# Cold-cache benchmark (macOS `sudo purge`)

Run `results/cold-cache-20261213` (copied to [measured/](measured/)). Commit e6b8d99
(script unchanged since b3c4ec2), clean tree, Apple M5, local SSD. 5 repetitions,
96 KiB index, 240 timed queries. Every result matched DuckDB.

```bash
.venv/bin/python -m examples.cold_cache --output results/cold-cache-20261213 --purge
```

## Method

- `sudo purge` runs before **every** (dataset, variant, repetition) block: 30 purges,
  each taking 0.15–0.55 s after the first (6.2 s).
- A block is 8 queries, so the first query in each block is fully cold. Later queries
  may reuse pages that earlier queries in the same block brought in.
- CertSkip reopens the file per query, so the footer is re-read. DuckDB uses a fresh
  connection per query.
- Indexes were built warm, before timing:

  | Dataset | Build | Proofs | Index |
  |---|---:|---:|---:|
  | NYC | 0.20 s | 541 | 10,272 B |
  | 1 GB | 2.67 s | 200 | 4,976 B |

**The purge was effective.** Every block shows physical disk reads of 37–273 MB
(`proc_pid_rusage`), stable across the 5 repetitions.

## Results

| Dataset | Variant | First (cold) query, median ms [min–max] | All queries p50 ms | p95 ms | 8-query block, median ms | Row groups skipped | Compressed MB read / skipped per query (planner) | Physical MB read per block |
|---|---|---:|---:|---:|---:|---:|---:|---:|
| NYC high | certificates off | 38.5 [34.2–47.2] | 10.72 | 38.49 | 119 | 0.4% | 61.9 / 0.3 | 40.7 |
| | **certificates on** | **28.2** [26.9–36.7] | **5.13** | **28.23** | **69** | 86.0% | 8.8 / 53.4 | 37.2 |
| | DuckDB | 63.5 [59.3–66.5] | 10.99 | 63.50 | 146 | — | — | 53.0 |
| 1 GB covered | certificates off | 87.6 [86.4–87.7] | 49.37 | 87.63 | 431 | 0% | 1,051.6 / 0 | 246.3 |
| | **certificates on** | **58.6** [57.8–62.3] | **25.62** | **58.58** | **238** | 80.0% | 210.3 / 841.2 | 235.9 |
| | DuckDB | 111.9 [107.0–117.0] | 42.95 | 111.87 | 413 | — | — | 273.1 |

p95 is set by the five cold first queries.

## Findings

1. **Certificates help when the cache is cold.**
   - NYC first query: 28.2 ms with certificates, against 38.5 ms without (1.36×) and
     63.5 ms for DuckDB (2.25×).
   - 1 GB first query: 58.6 ms, against 87.6 ms without (1.50×) and 111.9 ms for DuckDB
     (1.91×).
   - Whole 8-query block: 1.7–1.8× faster than certificates-off, and 1.7–2.1× faster
     than DuckDB.
2. **Physical I/O fell much less than the planner's byte counts suggest.**
   - Per block, certificates cut physical reads by only 8.6% on NYC (37.2 vs 40.7 MB)
     and 4.2% on 1 GB (235.9 vs 246.3 MB).
   - The planner's "compressed bytes skipped" (86%/80%) is an upper bound on the I/O
     avoided.
   - Late materialization already reads only the predicate columns. Even with
     certificates off, a 1 GB block physically reads 246 MB, not 8 × 1,052 MB.
   - The 8 queries in a block touch different row groups, so together they reach much
     of the predicate-column data; OS readahead may add more.
   - **The cold-cache gain therefore comes mostly from fewer column chunks decoded and
     fewer separate reads, not from proportionally fewer bytes read from disk.** We did
     not record physical reads per query, so we cannot separate these effects within a
     block.
3. **DuckDB is slowest on cold first queries.** It reads more physical data per block
   (53 and 273 MB) and opens a fresh connection per query. Warm, later queries narrow
   the gap: on 1 GB, DuckDB's p50 (42.95 ms) beats certificates-off (49.37 ms), but not
   certificates-on (25.62 ms).

## Limitations

- One machine with a local NVMe SSD. This is neither remote nor emulated-remote storage
  (Task 6 was not run).
- `purge` clears the unified buffer cache. The SSD's own cache is not controlled.
- 8 queries per block, so only 5 fully cold samples per variant.
- The per-block physical counter covers the whole process, including the per-query
  DuckDB connections.
