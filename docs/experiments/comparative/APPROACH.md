# Approach: CertSkip against competing data-skipping indexes

See `approach_diagram.png` for the one-page overview.

## Question

Does workload-adaptive absence-certificate indexing (CertSkip) prune more, use memory
better, run faster and adapt better than workload-independent multidimensional indexes
over immutable Parquet files? We did not assume CertSkip would win.

## What we compared

| ID | Baseline | How it decides which row groups to skip |
|---|---|---|
| A | Min/max zone maps | Parquet per-column min/max statistics |
| B | Composite Bloom filter | Hashed value tuples per row group; equality, or ranges of up to 64 combinations |
| C | Grid occupancy index | Fixed grid cells with one occupancy bitset per row group; skips when every intersecting cell is empty |
| D | Workload-independent certificates | CertSkip's verifier and selector over fixed tiles, with no query history |
| E | Static CertSkip | Certificates from training queries, without refresh |
| F | Adaptive CertSkip | The final `Phase3CertSkip`, which refreshes every 20 queries from the last 40 |
| G | Native DuckDB | No index; reference engine |

B, C and D are lightweight implementations written for this study. They are not
reproductions of published systems.

## Fairness rules

**Two tracks.**
- **Index only.** Every index only chooses the surviving row groups. All of them then run
  through the same native executor, with the DuckDB bypass off. This isolates the
  indexing technique.
- **End to end.** DuckDB, CertSkip with its cost-aware bypass, and adaptive CertSkip with
  every default. These include build, refresh, lookup and execution.

**Identical conditions for every variant:**
- the same files and queries;
- the same SQL result semantics;
- the same memory budgets: 16, 32, 64, 96, 128 and 256 KiB;
- the same warm-cache protocol.

**No tuning on the test set.** Training queries and evaluation queries are disjoint. The
grid resolution and boundary type are chosen from the data and the training queries only.

**Run order and repetitions.** Variant order is shuffled per query with fixed seeds.
There are 3 repetitions at 96 KiB.

**Memory.** Each baseline's resident structures are charged against the budget. Adaptive
CertSkip is charged its full state: index, proof cache and footer pool. Violations are
recorded, never hidden.

## Data and workloads

Only existing, hash-checked datasets were used:
- synthetic 1M-row correlated and independent files;
- NYC Taxi, January 2024 (2.96M rows, 60 row groups);
- synthetic 100 MB–1 GB for scalability.

The workloads:
- synthetic: high overlap, low overlap, independent random, composite equality and
  multi-column ranges;
- NYC: rare routes, frequent routes, mixed and ranges;
- a 400-query shift from high-overlap to low-overlap queries.

## Correctness checks

- Every query result is compared with DuckDB as a row multiset.
- Every skipped row group is checked against exact per-row-group ground truth.
- 17 new unit tests cover:
  - Bloom membership and false positives;
  - grid boundaries and ranges in 2D and 3D;
  - NULLs and unsupported predicates;
  - budget limits and stale-file invalidation;
  - randomized comparisons against DuckDB.

**Outcome:** 85,520 timed queries, 0 wrong results and 0 wrongly skipped row groups.
There were 320 small budget overruns, all in adaptive CertSkip at 16 KiB.

## Metrics

- **Pruning:** pruning %, pruning beyond min/max, and compressed bytes avoided.
- **Latency:** p50, p95 and p99.
- **Cost:** build time, refresh time, and break-even query count.
- **Memory:** actual memory used, and pruning per KiB.
- **Adaptation:** recovery after the workload shift.

## Headline result

**Real NYC data.** CertSkip prunes the most per byte:
- 86.8% with 10 KB;
- the grid: 62% with 33 KB;
- Bloom: 61% with 98 KB.

**Where CertSkip does not win.**
- Coarse synthetic correlation: a 312-byte grid ties it.
- Workload shifts: the grid is more robust.
- Point lookups: Bloom filters are faster.
- Independent data: nothing prunes.
