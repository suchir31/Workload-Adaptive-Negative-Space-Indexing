# CertSkip against competing data-skipping baselines

**Research question.** Does workload-adaptive absence-certificate indexing give better
pruning, memory efficiency, query performance and adaptability than workload-independent
multidimensional indexing, on existing immutable Parquet files?

**Short answer: it depends on the data.**
- **Real NYC Taxi data with skewed, recurring queries.** CertSkip clearly prunes more per
  byte than a grid occupancy index or composite Bloom filters.
- **The synthetic correlated data.** A 312-byte grid matches it exactly. That dataset's
  empty space is too coarse to need workload knowledge.
- **Independent data, and routes present in every row group.** Nothing prunes, including
  CertSkip.

All numbers below are measured in run `comparative-20261207b`. Raw data, tables and
figures are in [results/](results/); methods are in [README.md](README.md).

## Setup

**Environment.**
- Apple M-series (arm64), macOS 26.5, Python 3.9.6, pyarrow 19.0.1, DuckDB 1.4.5,
  numpy 2.0.2.
- Release native build, warm OS page cache.

**Datasets.** All are existing and hash-checked; nothing was regenerated.
- 1M rows, correlated, x and y in 0–99. 100 row groups; in every fifth row group x and y
  are independent.
- 1M rows, independent.
- NYC Taxi, January 2024: 2.96M rows in 60 row groups.
- Synthetic 100 MB, 500 MB and 1 GB.

**Low-correlation data.** No low-correlation dataset exists in the repository, and the
generator offers only correlated and independent. To avoid changing distributions, no new
one was made. The correlated file's independent band is the closest available.
**Update (Dec 13):** correlated TPC-H SF1 `lineitem` was later benchmarked ([TPC-H report](../docs/experiments/tpch/REPORT.md)). Sorted by shipdate, min/max already skips every jointly empty query and certificates add nothing. In generator order, certificates answer jointly empty queries in 0.05 ms vs 10.5–11.0 ms (certificates off) and 8.3–8.4 ms (DuckDB), but on matching queries DuckDB is faster (240.05 vs 283.45 ms p50) and over the 76/24 mix CertSkip never breaks even against DuckDB (69.5 vs 68.3 ms mean).

**Workloads.** Training and evaluation queries are disjoint. There are 100 evaluation
queries per workload.

| Workload | Data | Queries |
|---|---|---|
| high_overlap / low_overlap | Correlated | The existing selector templates, with narrowed evaluation queries |
| independent_random | Independent | The same templates |
| equality | Correlated | Points inside the training boxes |
| multi_range | Correlated | Boxes of width 2–24 |
| nyc_rare | NYC | The existing rare-route queries |
| nyc_frequent | NYC | The existing frequent routes, uncovered by training |
| nyc_mixed | NYC | Alternating rare and frequent routes |
| nyc_range | NYC | ±1 ranges around rare routes |
| Shift | Correlated | 200 high-overlap queries, then 200 low-overlap queries |

**Budgets and repetitions.**
- Budgets: 16, 32, 64, 96, 128 and 256 KiB.
- 3 repetitions at 96 KiB; 1 repetition at the other budgets.
- 3 repetitions for the shift at 96 KiB.
- Scalability: 8 queries × 5 at each size.

**Correctness.**
- **85,520 timed queries.**
- **0 result mismatches** against DuckDB.
- **0 incorrectly skipped row groups.** Every skip of every index-only variant was
  checked against exact per-group ground truth.
- **320 budget violations**, all from adaptive CertSkip. See [Finding 8](#8-a-budget-accounting-defect-in-adaptive-certskip).

Design choices that apply throughout:
- Grid and Bloom parameters are chosen from data and training queries only.
- Bloom range support is limited to enumerating at most 64 combinations. Every query's
  support status is recorded.
- Grid build time includes its full resolution search.
- The adaptive grid re-runs that search on the last 40 queries every 20 queries.

## Table 1 — Main comparison (96 KiB, index-only track unless marked)

| Workload | Baseline | Index bytes | Skipped % | Beyond min/max % | P50 ms | P95 ms | Build s |
|---|---|---:|---:|---:|---:|---:|---:|
| high_overlap | Min/max | 0 | 0.0 | 0.0 | 2.00 | 2.24 | 0 |
| | Composite Bloom | 97,596 | 12.8 | 12.8 | 2.20 | 2.53 | 0.02 |
| | **Grid** | **312** | **80.0** | 80.0 | 0.71 | 0.80 | 0.81 |
| | Workload-independent certificates | 56,144 | 72.8 | 72.8 | 0.69 | 2.04 | 5.80 |
| | **Static CertSkip** | 3,664 | **80.0** | 80.0 | **0.69** | 0.77 | 0.42 |
| | Adaptive CertSkip | 3,664 (56,500 charged) | 80.0 | 80.0 | 0.74 | 0.86 | 0.45 |
| | Native DuckDB | — | — | — | 2.72 | 3.02 | — |
| nyc_rare | Min/max | 0 | 0.4 | 0.0 | 7.45 | 10.45 | 0 |
| | Composite Bloom | 98,076 | 60.7 | 60.4 | 4.45 | 7.43 | 0.08 |
| | Grid | 32,844 | 62.0 | 61.7 | 3.66 | 7.30 | 2.00 |
| | Workload-independent certificates | 98,136 | 41.5 | 41.1 | 4.66 | 7.70 | 7.09 |
| | **Static CertSkip** | **10,272** | 86.8 | 86.4 | **2.60** | **6.25** | 0.47 |
| | Adaptive CertSkip | 15,184 (47,306 charged) | **89.6** | **89.2** | 3.90 | 7.53 | 0.19 |
| | Native DuckDB | — | — | — | 6.62 | 8.25 | — |
| | Static CertSkip + bypass (end-to-end) | 10,272 | 86.8 | 86.4 | 2.66 | 6.31 | 0.47 |

**End-to-end track.** In the end-to-end track (DuckDB, CertSkip with bypass, adaptive with
every default), the bypass always chose the native path, because every file is below its
256 MiB threshold. End-to-end CertSkip latency therefore equals its index-only latency
within 0.1 ms. Full rows are in `results/tables.md`.

## Table 2 — Memory efficiency (96 KiB)

Pruning per KiB is pruning beyond min/max divided by memory. Adaptive CertSkip memory is
its full charged state: index, proof cache, reader-footer pool and workload anchor.

| Workload | Baseline | Actual bytes | Beyond min/max % | % per KiB | MB avoided per query |
|---|---|---:|---:|---:|---:|
| high_overlap | Grid | 312 | 80.0 | **262.6** | 1.5 |
| | Static CertSkip | 3,664 | 80.0 | 22.4 | 1.5 |
| | Bloom | 97,596 | 12.8 | 0.13 | 0.2 |
| nyc_rare | **Static CertSkip** | 10,272 | 86.4 | **8.61** | 53.8 |
| | Grid | 32,844 | 61.7 | 1.92 | 38.4 |
| | Adaptive CertSkip | 47,306 | 89.2 | 1.93 | 55.6 |
| | Bloom | 98,076 | 60.4 | 0.63 | 37.6 |
| nyc_range | **Static CertSkip** | 9,656 | 58.6 | **6.21** | 36.3 |
| | Grid | 32,844 | 57.8 | 1.80 | 35.8 |
| | Bloom | 98,076 | 4.0 | 0.04 | 2.5 |
| nyc_mixed | **Static CertSkip** | 10,272 | 43.2 | **4.30** | 26.9 |
| | Grid | 32,844 | 28.3 | 0.88 | 17.7 |

**Budget sweep, nyc_rare (skipped %).** [Figure 1](results/fig1_pruning_vs_budget.png)
plots this and three other workloads.

| Budget | Static CertSkip | Adaptive CertSkip | Grid | Bloom | Workload-independent certificates |
|---|---:|---:|---:|---:|---:|
| 16 KiB | 86.8 | 55.2 | 47.8 | 7.0 | 0.4 |
| 64 KiB | 86.8 | 89.6 | 62.0 | 47.1 | 26.7 |
| 256 KiB | 86.8 | 89.6 | 72.1 | 84.3 | 47.5 |

## Table 3 — Workload sensitivity (skipped %, 96 KiB)

| Baseline | high_overlap | low_overlap | independent | equality | multi_range | nyc_rare | nyc_frequent | nyc_mixed | nyc_range |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| Min/max | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.4 | 0.0 | 0.2 | 0.0 |
| Composite Bloom | 12.8 | 0.0 | 0.0 | 78.4 | 7.2 | 60.7 | 0.0 | 30.6 | 4.0 |
| Grid | 80.0 | 80.0 | 0.0 | 80.0 | 80.0 | 62.0 | 0.0 | 28.6 | 57.8 |
| Workload-independent certificates | 72.8 | 80.0 | 0.0 | 80.0 | 44.8 | 41.5 | 0.0 | 18.3 | 24.9 |
| Static CertSkip | 80.0 | 80.0 | 0.0 | 80.0 | 80.0 | 86.8 | 0.0 | **43.4** | 58.6 |
| Adaptive CertSkip | 80.0 | 70.4 | 0.0 | 78.9 | 69.6 | **89.6** | 0.0 | 37.7 | **67.4** |

**P50 latency (ms)**, which is in `tables.md`:

| Workload | Static CertSkip | Grid | Bloom | Min/max | DuckDB |
|---|---:|---:|---:|---:|---:|
| equality | 0.63 | 0.66 | **0.53** | 1.79 | 2.18 |
| nyc_range | 8.77 | **8.55** | 14.84 | 15.06 | 13.27 |
| nyc_frequent | 32.07 | 32.15 | 32.22 | 31.93 | 43.58 |

## Table 4 — Adaptability (shift from high to low overlap at query 200, 96 KiB)

| Baseline | Pre-shift % | Queries 201–220 % | Post-shift average % | Recovery (queries) | Refreshes | Refresh s | Total s |
|---|---:|---:|---:|---|---:|---:|---:|
| Grid | 80.0 | 80.0 | 80.0 | 20 (never dropped) | 0 | 0 | **0.30** |
| Adaptive grid (re-tuned) | 80.0 | 80.0 | 80.0 | 20 | 20 | 14.90 | 15.23 |
| Workload-independent certificates | 72.0 | 80.0 | 80.0 | 20 | 0 | 0 | 0.31 |
| Static CertSkip | 80.0 | 60.0 | 51.6 | never | 0 | 0 | 0.36 |
| **Adaptive CertSkip** | 80.0 | 60.0 | **77.6** | **40** | 6 | 2.49 | 2.84 |
| Composite Bloom | 12.8 | 0.0 | 0.0 | — | 0 | 0 | 0.84 |
| Native DuckDB | — | — | — | — | — | — | 1.09 |

The same pattern holds at 32 and 256 KiB. See [Figure 4](results/fig4_shift_recovery.png).

## Table 5 — Build-inclusive totals (100 queries, 96 KiB)

| Workload | Baseline | Build s | Query s (including refresh) | Refresh s | Total s | Break-even vs min/max | Break-even vs DuckDB |
|---|---|---:|---:|---:|---:|---:|---:|
| nyc_rare | **Static CertSkip** | 0.47 | 0.28 | 0 | **0.75** | **96** | **121** |
| | Bloom | 0.08 | 0.44 | 0 | 0.52 | 24 | 35 |
| | Grid | 2.00 | 0.43 | 0 | 2.43 | 587 | 844 |
| | Adaptive CertSkip | 0.19 | 0.65 | 0.25 | 0.84 | 158 | 1,096 |
| | DuckDB | 0 | 0.67 | 0 | 0.67 | — | — |
| high_overlap | Static CertSkip | 0.42 | 0.07 | 0 | 0.49 | 320 | 207 |
| | Grid | 0.81 | 0.07 | 0 | 0.88 | 629 | 403 |
| | Adaptive CertSkip | 0.45 | 0.36 | 0.28 | 0.80 | never | never |
| nyc_mixed | Static CertSkip | 0.19 | 1.82 | 0 | 2.01 | 80 | 18 |
| | Adaptive CertSkip | 0.21 | 2.40 | 0.40 | 2.61 | never | 42 |

## Scalability (synthetic, 96 KiB, p50 ms)

| Size | Min/max | Grid | Static CertSkip | Static CertSkip + bypass | DuckDB | Grid build s | CertSkip build s |
|---|---:|---:|---:|---:|---:|---:|---:|
| 100 MB | 13.3 | 7.1 | 8.0 | 7.3 | 16.5 | 1.0 | 0.25 |
| 500 MB | 41.4 | 20.5 | 18.8 | 18.6 | 33.4 | 7.6 | 2.5 |
| 1 GB | 61.2 | **28.8** | 31.5 | 29.2 | 46.3 | 18.5 | 5.5 |

- Grid and CertSkip both prune 80% at every size, and Bloom prunes 0% (range queries).
- Grid uses 244–644 bytes; CertSkip uses 2,400–4,976 bytes.
- With only 40 samples per cell, p95 is noisy.

## Table 6 — Strengths and weaknesses (from the measurements above)

| Baseline | Best workload | Worst workload | Main advantage | Main limitation |
|---|---|---|---|---|
| Min/max | — | Every workload here: ≤0.4% | Free | Cannot see correlations |
| Composite Bloom | Synthetic equality (78.4%, fastest p50 0.53 ms) | Ranges: 0–7% at 96 KiB | Exact-point membership; cheap build (0.02–0.08 s) | Ranges only via enumeration; needs ~100–250 KiB to compete on NYC |
| Grid | Correlated synthetic data (80% at 312 B) | NYC mixed (28.6%) and rare (62%) | Workload-independent, so robust to shifts; tiny when the structure is coarse | Fixed cells waste bits on high-cardinality skewed domains; resolution search costs 2–18 s |
| Workload-independent certificates | low_overlap and equality (80%) | NYC (18–42%) | Exact certificates with no query history | Tiles rarely contain real queries; build 5.8–7.1 s |
| Static CertSkip | NYC rare (86.8% at 10 KB) | Shifted workloads (51.6% after shift) | Most pruning per byte on real data; cheapest lookup | Blind to queries outside its training regions |
| Adaptive CertSkip | NYC rare and range (89.6% and 67.4%) | Tight budgets (16 KiB) and stationary workloads (refresh cost) | Recovers after shifts (40 queries) | Refresh overhead; shares its budget with the proof cache and footer pool; a 16 KiB accounting overrun |
| DuckDB | Unprunable NYC frequent routes (43.6 ms, but slower than the native scan's 31.9 ms here) | — | No build, no memory | No data skipping beyond statistics |

## Findings and answers to the research questions

1. **CertSkip against fixed grids under recurring workloads.**
   - **Real data: yes.** On nyc_rare at 96 KiB, CertSkip prunes 86.8% with 10 KB; the
     grid prunes 62.0% with 33 KB. On nyc_mixed it is 43.4% against 28.6%.
   - **Grid matches it on NYC ranges** (58.6% against 57.8%) and on all synthetic
     workloads: 80% each, with the grid using 312 B against 3.7 KB.
   - **Why:** NYC's empty space is irregular and high-cardinality, about 260 location IDs
     per dimension. Equal cells either cost a great deal or merge rare routes with busy
     ones. The synthetic correlation (y = x) is captured by a 2×2 grid.
2. **Workload-driven candidates help a lot.** Certificates built from fixed tiles use the
   same verifier and selector but reach only:
   - 41.5% against 86.8% on nyc_rare;
   - 44.8% against 80% on multi_range;
   - 24.9% against 58.6% on nyc_range.

   They also take 12–15× longer to build. Only when queries happen to fall inside single
   tiles (low_overlap, equality) do they match.
3. **Bloom filters beat CertSkip** on exact composite equality: synthetic equality p50 is
   0.53 ms against 0.63 ms, at 78.4% pruning. Build cost is lowest (24 queries to break
   even on nyc_rare against 96). On NYC they need about 256 KiB to approach CertSkip
   (84.3% against 86.8%). They do not help ranges.
4. **Pruning beyond min/max:** CertSkip adds 80% on correlated synthetic data, and on NYC
   86.4% (rare), 58.6% (range) and 43.2% (mixed). Min/max alone prunes ≤0.4% everywhere.
5. **Pruning per byte:**
   - **Higher for CertSkip on NYC:** 8.61 against 1.92 %/KiB for the grid and 0.63 for
     Bloom on nyc_rare; 6.21 against 1.80 on nyc_range.
   - **Higher for the grid on synthetic data:** 262.6 against 22.4.
   - Counting adaptive CertSkip's full charged state (47 KB), its pruning per KiB on NYC
     (1.93) only equals the grid's.
6. **Shift recovery.**
   - Adaptive CertSkip recovers in 40 queries; static CertSkip never does (51.6%).
   - The grid has nothing to recover from: it is workload-independent and stays at 80%.
   - On this synthetic shift, the grid is the more robust choice.
   - Re-tuning the grid (the adaptive grid) costs 14.9 s and gains nothing.
7. **Construction overhead is justified for static CertSkip on real data.** It breaks even
   after 96 queries against min/max and 121 against DuckDB on nyc_rare. Adaptive CertSkip
   needs 158 queries against min/max on nyc_rare. On stationary synthetic workloads it
   never breaks even, because recurring refreshes (0.28 s per 100 queries) cost more than
   they save once static coverage is already complete.
8. **Larger budgets.** Static CertSkip is flat from 16 to 256 KiB: its useful certificates
   fit in about 10 KB. Bloom (7% → 84%), the grid (48% → 72%) and workload-independent
   certificates (0.4% → 47.5%) improve steadily with memory but never exceed CertSkip on
   nyc_rare.
9. **When memory is abundant**, CertSkip still leads on NYC, but by less: at 256 KiB it is
   86.8% against 84.3% for Bloom, at about 1/25 of the memory. On synthetic data there is
   no advantage at any budget.
10. **Pruning, not the execution engine, drives the gains.** In track 1 every index uses
    the same executor:
    - On nyc_rare, min/max with that executor runs at 7.45 ms against DuckDB's 6.62 ms,
      while CertSkip runs at 2.60 ms. The gain comes from pruning.
    - On synthetic data the executor alone is 1.36× faster than DuckDB (2.00 against
      2.72 ms), and pruning gives a further 2.9× (0.69 ms).
    - The bypass never fired (all files are below 256 MiB). End-to-end numbers equal the
      index-only ones.
11. **Workloads that favour grids:**
    - low-dimensional, coarse correlations;
    - shifting or unknown workloads;
    - range queries whose regions align with cells (nyc_range, where it ties).
12. **Workloads where CertSkip is unnecessary:** independent data and queries for values
    present in every row group (nyc_frequent). All indexes prune 0% there. CertSkip's
    overhead is small (32.07 against 31.93 ms on nyc_frequent; equal on independent
    data), but it buys nothing.
13. **Defensible conclusions.**
    - Workload-driven absence certificates give the most pruning per byte of the indexes
      evaluated, on real skewed data with recurring queries.
    - The benefit comes from workload-driven candidate selection, not from verification
      alone.
    - Workload-independent grids are competitive or better when the correlation is coarse
      or the workload shifts.
    - Bloom filters are preferable for point-equality lookups.
    - **We cannot claim universal superiority.** We also make no claim about Qd-tree, Pando
      or adaptive zone maps, which were not implemented.

## Additional measured observations

### Adaptive CertSkip's latency on NYC

Adaptive CertSkip is slower than static CertSkip on NYC (3.90 against 2.60 ms) because
of its reader-footer pool. The session charges a 25% share of its budget for cached
Parquet footers, and the NYC footer (71.5 KB) does not fit 24 KiB, so the file is
reopened for every query.

A dedicated interleaved check on nyc_rare at 96 KiB, 300 samples each
([results/raw/footer-check](results/raw/footer-check/)), shows this:

| Variant | P50 |
|---|---:|
| Static CertSkip, footer cached | 5.69 ms |
| Static CertSkip, footer re-read | 8.75 ms |
| Adaptive CertSkip (default) | 8.36 ms |
| Adaptive CertSkip, `reader_fraction=0.75` | 16.54 ms |

With `reader_fraction=0.75` the footer fits, but the index is starved: pruning drops to
0.4%.

These latencies come from a separate session; compare them only with each other. In
track 1, the non-session baselines share an uncharged 1 MiB footer pool, so this is a
fairness caveat in their favour against adaptive CertSkip.

### Early dip after the first refresh

Adaptive CertSkip dips before the shift too: 48% and 56% in queries 21–60, then back to
80%. Its first refresh rebuilds from the evaluation window instead of the training
workload. This is visible in Figure 4 and lowers its build-inclusive results.

### 8. A budget-accounting defect in adaptive CertSkip

With a 16 KiB budget on NYC (nyc_rare and nyc_range, both tracks, 320 query
observations), the session's charged state reached at most 16,522 bytes against 16,384
bytes. The cause:
1. After a refresh, `train()` checks the budget and the check passes.
2. Per-query telemetry updates then enlarge Python objects that were previously shared,
   such as the epoch counters and moving averages.

The violations were recorded, never hidden. The frozen core was not changed. A fix would
be to reserve headroom for these scalars, or to recheck after the update.

## Limitations

- **Single machine, warm cache.** There are 3 repetitions at 96 KiB but only 1 at the
  other budgets, so p95 and p99 at those budgets are single-run figures.
- **The synthetic data has a 100×100 integer domain** with diagonal correlation, which
  favours coarse grids. No low-correlation dataset was available for this study; see the TPC-H
  update above, where DuckDB is faster on matching queries.
- **The baselines are lightweight implementations in Python and numpy:**
  - grid lookup unpacks bitsets on every query (0.03–0.1 ms);
  - the Bloom filter uses vectorized numpy, not SIMD;
  - the grid's resolution search re-scans the data for every candidate.

  Optimized versions could reduce their lookup and build costs. Their pruning would not
  change.
- **Grid and Bloom dimensions** come from the training workload's columns: 2D here. 3D
  grids are tested for correctness but not benchmarked. The NYC VendorID term is ignored
  by both, conservatively.
- **The bypass never activated**: every evaluation file is below 256 MiB, apart from the
  scalability files, where pruning paid. The end-to-end track therefore mostly measures
  the same native path.
- **Memory scopes differ.** Adaptive CertSkip's charged state includes cache, footer pool
  and anchors; the others count index bytes only. Both are reported.
- **Cold cache:** A cold-cache run now exists (Apple M5, local SSD, `sudo purge` per block; see [cold-cache report](../docs/experiments/cold-cache/REPORT.md)); remote/object storage is still not evaluated.
- **Not done:** larger NYC files; 3D grid benchmarks; a native
  implementation of the grid and Bloom filters.

## Reproduction

See [README.md](README.md). The exact commands used:

```bash
.venv/bin/python -m pytest -q
.venv/bin/python -m comparative.run --output results/comparative-20261207b
.venv/bin/python -m comparative.footer_check --output results/comparative-20261207b/footer-check
MPLCONFIGDIR=/tmp/mpl .venv/bin/python -m comparative.analyze results/comparative-20261207b --out comparative/results
```
