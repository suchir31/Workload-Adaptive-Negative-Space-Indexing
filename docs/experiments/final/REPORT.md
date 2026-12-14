# CertSkip core: consolidated findings (Suchir) — December 2026

This report consolidates Suchir's measured results for the CertSkip core: certificate
selection, compiled lookup, memory accounting and adaptive indexing. It supersedes no
earlier artifact. Every number links to an existing measurement, and the historical
runs are preserved unchanged and hash-checked against
[baseline-sha256.json](../baseline-sha256.json). Large-scale execution benchmarking
(Madhurya) and the published-algorithm comparison (Krishna) are out of scope.

## Headline results (final code, contemporaneous controls)

Primary case: 1,000,000 correlated rows, seed 71, 98,304-byte budget, 100 row groups,
400 queries with a workload shift at query 200. Values are means of 3 repetitions
([rerun/summary-exact-fill-grid.csv](../optimization/rerun/summary-exact-fill-grid.csv)).

| | Default adaptive session (`cache_lookup`) | `original_periodic` (same session) | `original_static` (same session) |
|---|---:|---:|---:|
| Total time, 400 queries incl. refresh | **2.640 s** | 5.37 s | 3.94 s |
| Refresh overhead | **0.310 s** | 1.83 s | 0 |
| Post-shift pruning | **70.80%** | 54.51% | 0.00% |
| Recovery after the shift | **60 queries** | 60 queries | never |
| Resident peak (charged scope) | **22,269 B** | 98,029 B | 98,029 B |

- **96,000 timed query executions** in the adaptive rerun all matched native DuckDB as
  row multisets, and every charged state stayed within budget
  ([rerun/validation.json](../optimization/rerun/validation.json)).
- Across all eight correlated cases, `cache_lookup` reaches **68.8–71.8%** post-shift
  pruning and recovers in **60–80 queries**.
- Speedups against controls run at the same time: **2.03×** faster than
  `original_periodic` (5.37 → 2.64 s) with higher pruning, and **1.49×** faster than
  `original_static` (3.94 → 2.64 s), which prunes nothing after the shift. Refresh
  overhead is **5.9×** lower than periodic rebuilding (1.83 → 0.31 s).
- **85 tests passed** before the final fixes. **89 pass** after them; see
  [Final validation](#final-validation).

![Primary case, each change in turn](primary_stages.png)

## 1. How the core works

**Certificates.** A certificate is a verified claim that a row group of one specific
file version contains no row inside a region (a conjunction of per-column intervals).
Candidates come from the training workload. The native C++ verifier checks each
(candidate, row group) pair against the data. Queries contained in a certified region
skip that row group, and results stay exact.

**Greedy selection.** Each certificate has a byte cost and a benefit: the estimated
compressed bytes it lets each training query skip. The native selector repeatedly takes
the candidate with the best *marginal* benefit per byte. Under the default `overlap`
policy, a (query, row group) event that is already covered earns nothing again. It
stops when the budget is full or no candidate adds marginal benefit. The `independent`
policy ranks by standalone benefit and serves as the comparison baseline.

**Compiled index.** `CompiledIndex` stores accepted proofs per file version as column
signature → region → row-group bitmask. A query looks up its signature buckets instead
of decoding JSON certificates. The selector is charged this representation's actual
size, not the encoded certificate size.

**Proof cache and refresh.** The adaptive session sees only completed queries. Every
`epoch_size=20` queries it rebuilds from the last `window_size=40`. Verified outcomes,
including negative ones, are cached per (path, file-version token, canonical region
bytes). Only new regions or changed files are re-verified, and a replaced file
invalidates both its cache entries and its lookup. Publication is atomic after
snapshot checks. Trigger-based refresh skipping (`triggers=True`, the `full` policy) is
optional. The default is `cache_lookup` because it prunes more and recovers faster.

**Packing (final).**
1. *Fast path:* if the complete native-greedy selection of every positive-coverage
   proof fits in the charged representation, accept it in one step.
2. *Exact fill:* otherwise, start from the greedy prefix and test each remaining proof
   on a copy-on-write extension of the current index. Proofs that add no uncovered
   benefit are skipped before any trial.
3. *Trim:* if the approximate cost model under-charged shared metadata, trim to the
   exact bound.

## 2. Greedy vs independent certificate selection

The broad optimization study covered **72 selector cells**: 100k and 1M rows, seeds
71/103/211, correlated and independent data, two candidate generators, and budgets of
8,192, 24,576 and 65,536 B. On held-out estimated bytes avoided, greedy had **13 wins,
59 ties and 0 losses**
([selector_summary.csv](../optimization/measured/selector_summary.csv)).

- All 12 correlated wins came at the 65,536-byte budget. Independent ranking spent
  budget on redundant overlapping proofs: training redundancy was 0.264–0.440 for
  independent vs 0.000–0.188 for greedy. That cost up to **17.375 pp** of held-out
  pruning (1M rows, seed 211: 40.00% vs 22.625%).
- At smaller budgets both policies picked the same proofs, because broad nested
  rectangles already rank first by standalone benefit per byte.
- In the earlier single-seed study ([FINDINGS.md](../FINDINGS.md)), greedy matched
  independent pruning in all 9 combinations. At the largest high-overlap budget it used
  **33.3% less index memory** (115,881 vs 173,785 B; 320 vs 480 proofs) for identical
  bytes avoided.

## 3. Greedy vs exhaustive optimal selection

- **24 small 18-proof instances** (72 timed runs,
  [exact.csv](../optimization/measured/exact.csv)): greedy reached a mean of **0.9961** of
  the optimal training benefit (minimum 0.9419) in 0.03 ms. Independent ranking reached
  0.8999 (minimum 0.7143), and exhaustive search took 21.05 ms in Python.
- In the earlier study, greedy reached **100%** of optimal on both restricted instances
  ([optimal.csv](../measured/optimal.csv)).

These are sampled verified proofs, not a general approximation guarantee for plain greedy. The opt-in modified greedy selector (`certskip.selection.select_modified`) has a (1−1/e)/2 guarantee with respect to the additive cost estimate (Khuller, Moss & Naor 1999); compiled index bytes are checked separately. Plain greedy (the default) matched it on all 24 exact and 72 held-out instances ([report](../modified-greedy/REPORT.md)).

## 4. Compiled lookup and memory efficiency

- With the same selected proofs, `CompiledIndex` used **9,767–11,975 B** where the packed
  `CertificateIndex` used **32,422–98,300 B**, across 12 cells
  ([packing.csv](../optimization/measured/packing.csv)).
- Per-query pruning work fell from **2.12–4.83 ms** to **0.79–0.86 ms** once JSON decoding
  was removed ([lookup_summary.csv](../optimization/measured/lookup_summary.csv)).
- In the interleaved native control at 98,304 B, compiled lookup reached parity with
  native DuckDB: **7.197 ms vs 7.193 ms** per query on 1M rows. At 32,768 B, DuckDB was
  faster (6.999 vs 8.245 ms) ([native_summary.csv](../optimization/measured/native_summary.csv)).
- The final compact cache key (canonical region bytes in place of retained `Region`
  objects) lowered the primary-case resident peak from 34,461 to **22,269 B** with
  identical decisions.

## 5. Proof-cache reuse and refresh optimization

This ablation compares variants run in the same historical session
([adaptive_summary.csv](../optimization/measured/adaptive_summary.csv)):

| Variant | Total s | Refresh s | Verified / reused pairs |
|---|---:|---:|---:|
| `original_periodic` | 25.841 | 21.592 | 22,600 / 0 |
| `prepared` (hoisted preparation) | 23.951 | 19.714 | 22,600 / 0 |
| `lookup_only` | 22.530 | 19.792 | 22,600 / 0 |
| `cache_only` | 5.464 | 1.279 | 1,200 / 21,400 |
| `cache_lookup` (before packing fixes) | 4.166 | 1.261 | 1,200 / 21,400 |

Reusing cached verification outcomes cut verified pairs **19×** and refresh time
**16.9×**. Compiled lookup alone did not, because verification dominated refresh cost.

## 6. Corrected packing, fast path and exact fill

This rerun used the historical inputs, with fresh connections and contemporaneous
controls ([BEFORE_AFTER.md](../optimization/BEFORE_AFTER.md)).

| Stage (primary case) | `cache_lookup` total / refresh s | `full` total s / pruning % | `cache_lookup` resident B |
|---|---:|---:|---:|
| As found | 13.537 / 11.124 | 3.268 / 40.00 | 41,793 |
| + packing fast path | 2.702 / 0.312 | 2.509 / 67.20 | 34,461 |
| + compact cache key | 2.701 / 0.309 | 2.499 / 67.20 | 22,269 |
| + exact fill (final) | **2.640 / 0.310** | 2.440 / 67.20 | **22,269** |

Over the same period, the controls held steady: `original_periodic` measured 5.37 s in
every stage. That makes the 13.54 → 2.64 s change (**5.1×**) attributable to the
packing fix.

- **The fast path removed the main cost.** The as-found loop rebuilt a whole
  `CompiledIndex` for every trial proof: 849–933 constructions and ~1.1 s per build,
  versus 4 constructions and 0.007 s after.
- **Exact fill only matters when not every proof fits.** In this grid that means 100k
  rows at 32 KiB with `full`. There, total time fell 3.52 → 2.28 s and 3.50 → 2.30 s,
  and peak selected proofs halved (1,365 → 654). Pruning rose slightly (67.81 → 68.02%;
  63.09 → 63.33%).
- **The other 34 policy × case cells were unchanged.** Pruning, selection and charged
  bytes were identical, and timing differences (≤0.18 s) matched the noise of the
  unchanged controls.

## 7. Static vs adaptive indexing

The earlier study ([FINDINGS.md](../FINDINGS.md)) found that adaptation recovered pruning
but did not pay for itself: 26.1 s with refresh vs 4.7 s static, because refresh
re-verified everything. With proof reuse, compiled lookup and corrected packing, the
result reverses. In every correlated case the default adaptive session is now faster
than static and prunes far more after the shift (static prunes 0%).

## 8. All nine adaptive cases (final code)

Each cell shows total seconds / post-shift pruning % / recovery queries. Values are
means of 3 repetitions, with every policy run in the same session
([summary-exact-fill-grid.csv](../optimization/rerun/summary-exact-fill-grid.csv)).
Cases are rows · seed · budget B · data.

| Case | Static s / % | Periodic | **cache_lookup (default)** | full (triggers) | cache_lookup peak charged B |
|---|---|---|---|---|---:|
| 100,000 · 71 · 32,768 · correlated | 3.19 / 0.0 | 4.00 / 16.8 / 100 | 2.40 / 71.8 / 60 | 2.28 / 68.0 / 120 | 30,559 |
| 100,000 · 71 · 98,304 · correlated | 3.45 / 0.0 | 4.06 / 55.0 / 60 | 2.35 / 71.8 / 60 | 2.16 / 68.2 / 120 | 30,559 |
| 100,000 · 103 · 32,768 · correlated | 3.17 / 0.0 | 3.95 / 16.7 / 80 | 2.38 / 69.9 / 80 | 2.30 / 63.3 / 140 | 32,165 |
| 100,000 · 103 · 98,304 · correlated | 3.49 / 0.0 | 4.13 / 52.3 / 80 | 2.43 / 69.9 / 80 | 2.22 / 63.5 / 140 | 32,165 |
| 1,000,000 · 71 · 32,768 · correlated | 3.81 / 0.0 | 5.55 / 16.6 / 100 | 2.74 / 70.8 / 60 | 2.52 / 67.2 / 120 | 23,293 |
| 1,000,000 · 71 · 98,304 · correlated | 3.94 / 0.0 | 5.37 / 54.5 / 60 | 2.64 / 70.8 / 60 | 2.44 / 67.2 / 120 | 23,293 |
| 1,000,000 · 103 · 32,768 · correlated | 3.75 / 0.0 | 5.44 / 16.7 / 80 | 2.69 / 68.8 / 60 | 2.53 / 62.4 / 140 | 24,071 |
| 1,000,000 · 103 · 98,304 · correlated | 3.87 / 0.0 | 5.30 / 51.8 / 80 | 2.64 / 68.8 / 60 | 2.45 / 62.4 / 140 | 24,071 |
| 1,000,000 · 71 · 98,304 · random | 3.76 / 0.0 | 3.93 / 0.0 / NA | 3.99 / 0.0 / NA | 3.80 / 0.0 / NA | 9,219 |

`full` is 0.08–0.22 s faster than `cache_lookup` on correlated data, but it prunes 3.6–6.6 pp less and
recovers 60–80 queries later. `cache_lookup` therefore stays the default and triggers
stay optional. At 32 KiB, `original_periodic` reaches only ~16.7%, because its encoded
certificates fit far fewer proofs in the same budget.

![All nine cases](nine_cases.png)

## Final validation

- **Connection-reuse regression fix.** `OptimizedCertSkip` accepted
  `reuse_connection=True` but ignored it, and it allowed `execute()`/`train()` on a
  closed session. Both now behave as in `CertSkip`: lazy session-owned connection,
  idempotent `close()`, context manager, and `RuntimeError` after close. The default
  remains fresh connections, so standalone benchmarking is unchanged. New tests cover
  ownership and close for both session classes, plus fresh-vs-reused equivalence across
  refreshes.
- **Correctness under reuse** ([validation.json](validation.json)): in all 9 cases,
  `cache_lookup` with fresh connections, `cache_lookup` with reused connections, and
  `full` with reused connections ran the full 400-query streams. All 10,800
  results matched native DuckDB. Fresh and reused sessions made identical pruning,
  refresh and memory decisions, and every charged state stayed within budget. This run
  is correctness-only and makes no timing claims.
- **Property tests** cover compiled cost accounting (exact, shared region state),
  zero-benefit and zero-*marginal*-proof elimination in both the fast path and the
  exact-fill path, cache invalidation on file replacement, atomic publication on failed
  snapshots, and causal workload windows.
- **Suite:** 89 Python tests pass (85 before the fixes, plus 4 new), the fresh CMake
  build with `fast_engine.cpp` compiles, and CTest passes. The demo, selector review,
  README CLI workflow and `certskip benchmark` all run. Every study script parses its
  arguments.
- **Preservation:** every historical artifact matches `baseline-sha256.json`. The
  timed source of each rerun stage is archived in
  [rerun/source/](../optimization/rerun/source/). The current `optimized.py` differs from
  the timed exact-fill snapshot only in the session connection and closed-state checks.
  The default fresh-connection path takes the same algorithmic decisions.

## Memory: charged vs total process memory

"Charged" bytes are what the budget governs: the published compiled index, the bounded
proof cache, refresh-anchor and file-token metadata, and a 512-byte scalar reserve,
plus 512 B more during builds. They are **not process RSS**. Outside the budget are the
candidate and coverage pools, the observation window, old/new staging during a build,
Arrow and DuckDB buffers, file metadata, output tables and any reused DuckDB
connection. Shared objects are conservatively counted twice. Byte savings are
**estimated from Parquet compressed-column metadata**, not measured disk I/O.

## Limitations

- These are synthetic two-column workloads with fixed query templates: 100 row groups,
  2 seeds per adaptive cell (3 for selectors), one machine, cached small files. There
  is no claim about physical I/O or other data distributions.
- Historical and rerun timings are not paired. Between sessions the unchanged
  `original_periodic` control fell from ~25.8 s to ~5.4 s, so speedups here use only
  contemporaneous controls.
- On random data with no verifiable proofs, `cache_lookup` is about 6% slower than
  static (3.99 vs 3.76 s), because it still pays empty refreshes. `full` avoids this by
  skipping refreshes.
- Greedy's optimality evidence comes from small sampled instances. The opt-in modified greedy selector (`certskip.selection.select_modified`) has a (1−1/e)/2 guarantee with respect to the additive cost estimate (Khuller, Moss & Naor 1999); compiled index bytes are checked separately. Plain greedy (the default) matched it on all 24 exact and 72 held-out instances ([report](../modified-greedy/REPORT.md)).
  There is still no guarantee for the nonadditive compiled-bytes objective.
- Lookup is still linear once per file per query. The session is single-process and
  serialized by a lock, and the proof cache is not persisted across processes.
- Saved indexes use the original reverifying loader. `CompiledIndex` must only be
  built from trusted, verified certificates.

## Reproduce

```sh
.venv/bin/python -m pytest -q
.venv/bin/cmake -S . -B build/cmake -DPython_EXECUTABLE="$PWD/.venv/bin/python"
.venv/bin/cmake --build build/cmake --parallel 2 && .venv/bin/ctest --test-dir build/cmake --output-on-failure

# Selector, lookup and adaptive ablations (historical study; see optimization/PROTOCOL.md)
MPLCONFIGDIR=/tmp/certskip-mpl .venv/bin/python -m examples.optimization_study --phase selectors
MPLCONFIGDIR=/tmp/certskip-mpl .venv/bin/python -m examples.optimization_study --phase lookup
MPLCONFIGDIR=/tmp/certskip-mpl .venv/bin/python -m examples.optimization_study --phase adaptive

# Packing rerun on the historical inputs (needs results/optimization-study datasets);
# the runner refuses an output directory that already holds measurements.
.venv/bin/python -m examples.adaptive_packing_rerun --output results/<new-dir>/exact-fill-grid --scope all
.venv/bin/python -m examples.analyze_adaptive_rerun results/<new-dir>

# Final correctness validation and figures
.venv/bin/python -m examples.final_validation --output results/<new-dir>/validation.json
MPLCONFIGDIR=/tmp/certskip-mpl .venv/bin/python -m examples.final_figures
```
