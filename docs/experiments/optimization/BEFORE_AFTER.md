# Adaptive Packing: Before-versus-After Rerun — December 4, 2026

This rerun isolates three successive changes to `certskip/optimized.py` refresh packing and
re-times them against contemporaneous controls on the original adaptive inputs. The inputs
were 400-query streams with a workload shift at query 200, 100 row groups, and windows of
`epoch_size=20` and `window_size=40`. **96,000 timed query executions** (52,800 in the first
three stages + 43,200 in the exact-fill grid) matched native DuckDB as row multisets. Every
query and build stayed within its charged budget, static pruning matched the historical run
per query, and the causal workload window was asserted before every query
([validation.json](rerun/validation.json)). The historical datasets and
[measured/](measured/) artifacts were hash-checked as unchanged before and after timing.
**85 tests pass** (89 after the final connection fixes; see the [consolidated report](../final/REPORT.md)).

## Stages

| Stage | Source | Change |
|---|---|---|
| as-found | [optimized.py](rerun/source/optimized.py) | Code as found before the rerun |
| packing-only | [optimized-packing-fastpath.py](rerun/source/optimized-packing-fastpath.py) | If the complete native-greedy selection fits in the charged representation, accept it without the trial loop |
| final-grid | [optimized-fastpath-compact-cache.py](rerun/source/optimized-fastpath-compact-cache.py) | + proof-cache keys are canonical region bytes instead of retained `Region` object graphs |
| exact-fill | [optimized-exact-fill.py](rerun/source/optimized-exact-fill.py) (algorithmically identical to the final `certskip/optimized.py`, which later added only session connection/closed-state checks) | + over-budget fill builds trials copy-on-write from the previous index and skips proofs with zero marginal coverage |

The as-found and packing-only stages ran on the primary cell only. The final-grid and
exact-fill stages ran on all 9 historical adaptive cases × 4 policies × 3 repetitions.

## Primary cell (1,000,000 correlated rows, seed 71, 98,304 B; mean of 3 repetitions)

| Stage | Policy | Total s | Refresh s | Post-shift pruning % | Recovery (queries) | Resident peak B | Peak selected |
|---|---|---:|---:|---:|---|---:|---:|
| as-found | `cache_lookup` | 13.537 | 11.124 | 70.80 | 60 | 41,793 | 1,520 |
| as-found | `full` | 3.268 | 0.637 | 40.00 | 120 | 40,374 | 960 |
| packing-only | `cache_lookup` | 2.702 | 0.312 | 70.80 | 60 | 34,461 | 640 |
| packing-only | `full` | 2.509 | 0.097 | 67.20 | 120 | 36,767 | 640 |
| final-grid | `cache_lookup` | 2.701 | 0.309 | 70.80 | 60 | 22,269 | 640 |
| final-grid | `full` | 2.499 | 0.095 | 67.20 | 120 | 25,051 | 640 |
| exact-fill | `cache_lookup` | 2.640 | 0.310 | 70.80 | 60 | 22,269 | 640 |
| exact-fill | `full` | 2.440 | 0.100 | 67.20 | 120 | 25,051 | 640 |
| contemporaneous | `original_static` | 3.94–4.01 | 0 | 0.00 | NA | 98,029 | 262 |
| contemporaneous | `original_periodic` | 5.37 | 1.79 | 54.51 | 60 | 98,029 | 262 |

([primary_before_after.csv](rerun/primary_before_after.csv),
[summary-exact-fill-grid.csv](rerun/summary-exact-fill-grid.csv)). Recovery means the first
post-shift 20-query bin that reaches 90% of the variant's pre-shift mean (queries 101–200)
and holds it for the next bin. NA means no target was reached. It does not mean zero.

**Where the time went.** The as-found pack loop rebuilt a complete `CompiledIndex` for every
trial proof. Profiling one training build shows **849–933 `CompiledIndex.__init__` calls and
~1.08–1.11 s in `pack`**. After the fast path the same build makes **4 calls** and spends
**0.007 s** in pack ([profile-before-98304.txt](rerun/profile-before-98304.txt),
[profile-after-98304.txt](rerun/profile-after-98304.txt)). That loop is why as-found
`cache_lookup` spent 11.1 s of its 13.5 s on refresh. The fast path removes this cost
without changing `cache_lookup` pruning (70.80%). It also raises `full` post-shift pruning
from 40.00% to 67.20%, because `full` now keeps the complete positive-coverage selection
and no longer keeps a trimmed one. The compact cache key changes no decisions. It lowers
the resident peak by ~12 KB at every policy (34,461 → 22,269 B for `cache_lookup`).

## All cases: effect of the exact-fill edit (paired against final-grid)

The fast path covers every case where all positive coverage fits. The exact-fill edit only
runs when it does not fit, which in this grid means 100,000 rows at 32,768 B:

| Case | Policy | Total s | Refresh s | Post-shift pruning % | Peak selected | Peak charged B |
|---|---|---:|---:|---:|---:|---:|
| 100k / 71 / 32 KiB | `full` | 3.52 → **2.28** | 1.389 → **0.147** | 67.81 → 68.02 | 1,365 → 654 | 32,734 → 32,610 |
| 100k / 103 / 32 KiB | `full` | 3.50 → **2.30** | 1.321 → **0.138** | 63.09 → 63.33 | 1,051 → 661 | 32,644 → 32,768 |

In the other 34 policy × case cells, pruning, peak selected proofs, and peak charged bytes
were identical. Wall time was within ±0.18 s, the same spread as the unchanged
`original_*` controls ([exact_fill_vs_final_grid.csv](rerun/exact_fill_vs_final_grid.csv)).
Skipping zero-marginal proofs halves the selected set with no loss in pruning, and the
small pruning gain comes from budget freed for proofs with new coverage.

## Whole grid versus the historical optimization study

Taken from [all_cases_before_after.csv](rerun/all_cases_before_after.csv) and
[complete_grid.png](rerun/complete_grid.png):

- `full` post-shift pruning on correlated data rose from **7.4–32.7%** historically to
  **62.4–68.2%**. In two 32 KiB cells historical `full` never recovered (NA). It now
  recovers in 120–140 queries.
- `cache_lookup` reaches **68.8–71.8%** post-shift pruning and recovers in **60–80
  queries** in every correlated cell. That matches or beats `original_periodic`, which
  needs 60–100 queries and reaches only 16.6–55.0%, and `cache_lookup` uses a fraction of
  its memory.
- The 1,000,000-row random-data control is unchanged: no verified proofs, 0% pruning, and
  `full` at 3.80 s versus 3.76 s for `original_static`.

**Caveat on timings.** The historical timings are not paired with these. The
`original_periodic` control itself fell from ~25.8 s to ~5.4 s between the two sessions.
Use the contemporaneous `original_*` rows and the paired stages above when attributing
speedups. "Charged bytes" is the published proof/decision state plus fixed reserves. It is
not RSS: candidate/coverage pools, Arrow/DuckDB buffers, and old/new build staging fall
outside it.

## Reproduce

```bash
# Use a new directory: the runner refuses one that already holds measurements.
.venv/bin/python -m examples.adaptive_packing_rerun --output results/<new-dir>/exact-fill-grid --scope all
# Analysis expects as-found-primary/, packing-only-primary/ and final-grid/ beside it
# (the archived run is results/adaptive-packing-rerun-20261204).
.venv/bin/python -m examples.analyze_adaptive_rerun results/adaptive-packing-rerun-20261204
```

The runner refuses to write into an output directory that already holds measurements, and
it aborts if the timed source or the historical artifacts change mid-run. Raw per-query
CSVs stay under the gitignored `results/` directory. Manifests (with input hashes and
source hashes), per-stage summaries, plots, profiles, and source snapshots are in
[rerun/](rerun/).

![Primary before/after](rerun/primary_before_after.png)

![Recovery and overhead](rerun/recovery_and_overhead.png)

![Complete grid](rerun/complete_grid.png)

![Memory and selection](rerun/memory_and_selection.png)
