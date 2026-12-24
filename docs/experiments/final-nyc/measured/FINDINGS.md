# Final frozen Phase3: NYC Taxi evaluation

Completed 20,800 timed result checks: **0 mismatches**, no charged memory-budget violations. Core source hashes and dataset hash remained unchanged.

## Method

Existing NYC TLC January 2024 yellow-taxi data: 2,964,624 rows, 60 row groups, 62,322,017 bytes. Source and preparation command: `HANDOVER.md`. Full SHA-256: `24c7bfb8e95590afdd085425f9f17bb1c9c7e0467f67c19b7d535f80f8299758`. Schema, distributions, source hash, environment and complete query streams are in `manifest.json`.

Five repetitions after untimed warm-up. Every query interleaves all four variants in seeded shuffled order; scenario/budget order is also shuffled each repetition. All queries use SELECT *, with exact duplicate-preserving result verification outside timers. Native DuckDB reuses a connection and view. Static and adaptive start from the same training workload and candidate settings; static refresh is disabled with an epoch longer than the stream. The disabled baseline is an untrained final session with refresh disabled; ordinary Parquet statistics and all execution optimizations remain enabled.

The historical rare-route workload supplies eight training routes (5–50 total trips each). Evaluation adds VendorID=2, so training and evaluation predicates differ. High coverage samples these routes; partial alternates these with the eight most frequent routes; zero uses only frequent routes (8,766–21,883 trips each). These labels describe initial training coverage, not guaranteed adaptive coverage. The shift stream has 400 queries, changing after query 200 to the next eight rare routes in lexicographic order. No measured adaptive session sees future query history. Stationary streams have 40 queries. Seed=71; candidate strategy=queries, candidate limit=48, window=40, adaptive epoch=20. No query was removed based on its outcome.

## Query latency and pruning

p50/p95 pool the repeated query samples and **include synchronous refresh costs**. Speedup is native DuckDB p50 divided by variant p50. A value below 1 is slower than DuckDB. Cert pruning excludes groups pruned by ordinary statistics. DuckDB row-group counts are not instrumented and are reported as NA.

| KiB | Workload | Variant | p50 ms | p95 ms | Speedup | Cert pruning % |
|---:|---|---|---:|---:|---:|---:|
| 32 | high | duckdb | 7.693 | 10.671 | 1.00× | NA |
| 32 | high | disabled | 10.527 | 14.720 | 0.73× | 0.00 |
| 32 | high | static | 4.840 | 9.194 | 1.59× | 85.25 |
| 32 | high | adaptive | 4.845 | 10.188 | 1.59× | 87.04 |
| 32 | partial | duckdb | 40.691 | 91.248 | 1.00× | NA |
| 32 | partial | disabled | 33.190 | 56.175 | 1.23× | 0.00 |
| 32 | partial | static | 33.379 | 50.442 | 1.22× | 42.96 |
| 32 | partial | adaptive | 33.949 | 57.516 | 1.20× | 34.71 |
| 32 | zero | duckdb | 52.251 | 82.850 | 1.00× | NA |
| 32 | zero | disabled | 38.893 | 50.001 | 1.34× | 0.00 |
| 32 | zero | static | 39.006 | 50.989 | 1.34× | 0.00 |
| 32 | zero | adaptive | 38.875 | 55.786 | 1.34× | 0.00 |
| 32 | shift | duckdb | 7.836 | 10.549 | 1.00× | NA |
| 32 | shift | disabled | 10.833 | 15.304 | 0.72× | 0.00 |
| 32 | shift | static | 9.341 | 14.183 | 0.84× | 42.95 |
| 32 | shift | adaptive | 5.069 | 13.555 | 1.55× | 78.67 |
| 96 | high | duckdb | 7.511 | 9.777 | 1.00× | NA |
| 96 | high | disabled | 10.272 | 13.786 | 0.73× | 0.00 |
| 96 | high | static | 4.687 | 9.158 | 1.60× | 85.25 |
| 96 | high | adaptive | 4.839 | 9.238 | 1.55× | 87.04 |
| 96 | partial | duckdb | 27.578 | 102.346 | 1.00× | NA |
| 96 | partial | disabled | 33.610 | 50.517 | 0.82× | 0.00 |
| 96 | partial | static | 33.955 | 49.540 | 0.81× | 42.96 |
| 96 | partial | adaptive | 34.561 | 55.083 | 0.80× | 34.71 |
| 96 | zero | duckdb | 52.576 | 103.353 | 1.00× | NA |
| 96 | zero | disabled | 38.754 | 52.571 | 1.36× | 0.00 |
| 96 | zero | static | 39.337 | 54.327 | 1.34× | 0.00 |
| 96 | zero | adaptive | 39.603 | 56.551 | 1.33× | 0.00 |
| 96 | shift | duckdb | 7.951 | 12.521 | 1.00× | NA |
| 96 | shift | disabled | 10.958 | 17.778 | 0.73× | 0.00 |
| 96 | shift | static | 9.516 | 17.723 | 0.84× | 42.95 |
| 96 | shift | adaptive | 5.102 | 12.487 | 1.56× | 82.94 |

## Workload shift: total cost and recovery

Times below are means over five complete 400-query streams; total includes refresh, but excludes the separately reported initial build and correctness checks. Recovery is the end of the first post-shift 20-query block reaching 90% of pre-shift certificate pruning, sustained in the next block. A missing recovery means it was not demonstrated within the stream. Peak charged memory is the maximum observed after a build or query, not transient allocator peak or process RSS.

| KiB | Variant | Total s | Initial build s | Refresh s | Post-shift pruning % | Recovery queries by repetition | Peak charged bytes |
|---:|---|---:|---:|---:|---:|---|---:|
| 32 | duckdb | 3.217 | 0.000 | 0.000 | NA | [] | 0 |
| 32 | disabled | 4.509 | 0.000 | 0.000 | 0.00 | [null, null, null, null, null] | 1838 |
| 32 | static | 3.387 | 0.082 | 0.000 | 0.00 | [null, null, null, null, null] | 18206 |
| 32 | adaptive | 2.790 | 0.080 | 0.412 | 74.71 | [60, 60, 60, 60, 60] | 32154 |
| 96 | duckdb | 3.460 | 0.000 | 0.000 | NA | [] | 0 |
| 96 | disabled | 4.862 | 0.000 | 0.000 | 0.00 | [null, null, null, null, null] | 1838 |
| 96 | static | 3.677 | 0.084 | 0.000 | 0.00 | [null, null, null, null, null] | 18206 |
| 96 | adaptive | 2.741 | 0.082 | 0.238 | 78.86 | [40, 40, 40, 40, 40] | 44752 |

## Causes, unfavorable results and limits

- **32 KiB:** static high-coverage p50 is 2.18× faster than disabled pruning, versus 1.59× native DuckDB. Zero-coverage static speedup is 1.34× native. Adaptive shift execution totals 2.790 s versus static 3.387 s, with 0.412 s spent refreshing.
- **96 KiB:** static high-coverage p50 is 2.19× faster than disabled pruning, versus 1.60× native DuckDB. Zero-coverage static speedup is 1.34× native. Adaptive shift execution totals 2.741 s versus static 3.677 s, with 0.238 s spent refreshing.
- 32 KiB static high coverage: 411 certificates, 7,752 index bytes, 18,206 charged session bytes; mean 51.425/60 groups skipped including statistics and 53,132,917 estimated compressed bytes avoided per query. At shift query 221 in repetition 1, adaptation retains 539 certificates with 32,154 charged bytes.
- 32 KiB partial coverage: adaptive total 1.057 versus static 0.988 seconds. Certificate pruning is 34.71% adaptive versus 42.96% static. A refresh from a short mixed history need not improve the next queries.
- 96 KiB static high coverage: 411 certificates, 7,752 index bytes, 18,206 charged session bytes; mean 51.425/60 groups skipped including statistics and 53,132,917 estimated compressed bytes avoided per query. At shift query 221 in repetition 1, adaptation retains 847 certificates with 44,752 charged bytes.
- 96 KiB partial coverage: adaptive total 1.023 versus static 0.943 seconds. Certificate pruning is 34.71% adaptive versus 42.96% static. A refresh from a short mixed history need not improve the next queries.
- The static selected pool fits both budgets, so the larger budget does not improve its coverage. During the mixed-history shift transition the larger budget retains more certificates, consistent with faster recovery. This does not establish that the full 96 KiB is required.
- Partial-workload medians are unstable because exactly half the queries are cheap rare routes and half are expensive frequent routes. Native p50 changes from 40.691 to 27.578 ms across budget-labelled runs although DuckDB has no index budget. Do not interpret this as a memory-budget effect. Its whole-stream totals are much closer (1.540 versus 1.514 seconds). All samples are retained.
- Zero-coverage speedups are execution-engine benefits: compare the disabled baseline directly with indexed variants. Certificates contribute no measured pruning there and add construction cost.
- Automatic execution routing to DuckDB occurred on **0** CertSkip queries. Adaptive index bypass was active on **200** adaptive queries; these are different mechanisms. This 62.3 MB file is below the frozen 256 MiB execution-bypass threshold, even when native execution is slower.
- Rare route pairs are absent from many row groups even when individual-column min/max statistics overlap their values. Their conjunction certificates therefore avoid reading whole groups. Frequent routes occur widely and the initially trained rare-route certificates do not cover them. Sparse output materialization and batching can benefit the disabled baseline too; the static-versus-disabled comparison isolates the additional certificate benefit.
- Adaptive refresh incurs verification and selection costs after observed workload changes. Recovery is measured from actual certificate skips, not inferred from a refresh event. Benefits should be judged by the whole-stream totals including refresh, and by initial build cost for short-lived sessions.
- Warm OS cache, one machine, one month, one seed and five repetitions. The rare-route test is deliberately a coverage stress case inherited from the existing benchmark, not a traffic-weighted production workload. Frequent routes provide a control with no initial certificate coverage. No cold-storage or physical disk I/O claims are supported. Estimated bytes avoided are compressed row-group estimates, not measured physical I/O.
- Budget checks use the frozen implementation's charged accounting (index, reader metadata, refresh state and reserve). Query results, query-history containers, DuckDB memory and temporary allocations are outside that charge; this does not establish a whole-process memory cap. The raw CSV includes index bytes and charged session bytes separately.
- DuckDB uses its default optimizer and parallelism; Phase3 uses its frozen defaults. Both return full rows. Index construction is reported separately and is not amortized into query p50. The correctness oracle and verification can influence caches between timed calls; all variants are interleaved under the same procedure.

## Reproduce

```bash
MPLCONFIGDIR=/tmp/certskip-mpl .venv/bin/python -m examples.final_nyc_taxi --output results/final-nyc-taxi-reproduction --repeats 5
.venv/bin/python -m examples.final_nyc_report --output results/final-nyc-taxi-reproduction
```

The runner refuses to overwrite an existing output directory. It reuses the existing dataset, workload helper, result checker and frozen session. No core implementation or previous experimental artifact was changed.

Files: `queries.csv`, `builds.csv`, `raw.json`, `summary.csv`, `manifest.json`, `repetitions.csv`, `latency.png`, `pruning.png`, `adaptive_recovery.png`. Raw row-group read/skip counts, estimated bytes avoided, bypass reason and correctness status are retained per query.

Validation after benchmarking: **106 passed in 6.19s** (`tests.txt`).
Arrow emitted sandbox sysctl permission warnings; see execution.log. No change of environment or tuning between variants.
