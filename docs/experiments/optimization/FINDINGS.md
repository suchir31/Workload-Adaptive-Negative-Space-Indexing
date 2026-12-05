# CertSkip Optimization Study Findings — December 4, 2026

All four phases of the optimization study (`selectors`, `lookup`, `adaptive`, and `native`) completed with **65,472 timed query results** verified as row multisets against ordinary DuckDB Parquet SQL (`all_correct: true`, [validation.json](measured/validation.json)). Every measured index and session state stayed within its stated budget (`all_budgets_pass: true`), row-group read plus skipped counts always totaled 100, and causal workload windows were asserted before every adaptive query. Outside timed runs, **58 tests pass** ([tests.txt](measured/tests.txt)).

The original baseline algorithms (`certskip/engine.py`, `session.py`, `predicates.py`, `candidates.py`) and original measurements in [docs/experiments/measured](../measured/RESULTS.md) were left unchanged and verified against [baseline-sha256.json](../baseline-sha256.json).

## 1. Broad Selector Evaluation (Greedy vs. Independent Ranking)

Across **72 selector cells** (100,000 and 1,000,000 rows; seeds 71, 103, 211; `correlated` and `independent` data; `queries` and `merged` candidate generators; fixed budgets 8,192 / 24,576 / 65,536 bytes), greedy achieved **13 wins, 59 ties, and 0 losses** on held-out estimated bytes avoided ([selector_summary.csv](measured/selector_summary.csv)):

| Rows | Data | Generator | Mean greedy − independent pruning (pp) | Wins / ties / losses |
|---:|---|---|---:|---|
| 100,000 | correlated | queries | +2.590 | 3 / 6 / 0 |
| 100,000 | correlated | merged | +2.528 | 3 / 6 / 0 |
| 100,000 | independent | queries | 0.000 | 0 / 9 / 0 |
| 100,000 | independent | merged | +0.014 | 1 / 8 / 0 |
| 1,000,000 | correlated | queries | +2.604 | 3 / 6 / 0 |
| 1,000,000 | correlated | merged | +2.528 | 3 / 6 / 0 |
| 1,000,000 | independent | queries | 0.000 | 0 / 9 / 0 |
| 1,000,000 | independent | merged | 0.000 | 0 / 9 / 0 |

All 12 correlated wins occurred at the **65,536-byte** budget (with ties across all 48 cells at 8,192 and 24,576 bytes). Correlated candidate pools contained substantial non-nested rectangle overlap (62–72 non-nested overlap pairs for `queries`; 268–324 for `merged`) and pool redundancy (0.528–0.576 for `queries`; 0.828–0.857 for `merged`, [generator_diagnostics.csv](measured/generator_diagnostics.csv)). At 65,536 bytes, independent ranking spent budget on redundant overlapping proofs (training redundancy 0.264–0.440 vs. 0.000–0.188 for greedy), lowering held-out pruning by up to **17.375 pp** (1,000,000 rows, seed 211, `queries`: 40.00% vs. 22.625%, saving 322,444 estimated bytes/query) and **11.875 pp** (1,000,000 rows, seed 71, `merged`: 56.875% vs. 45.00%). Independent random data yielded zero verified proofs at 1,000,000 rows for both policies.

In the **24 small 18-proof exact comparisons** (72 timed runs, [exact.csv](measured/exact.csv)), greedy reached **0.9961 mean quality** (min **0.9419**) in **0.03 ms** mean, compared with **0.8999 mean quality** (min **0.7143**) in **0.02 ms** mean for independent ranking and **21.05 ms** mean for Python exhaustive search.

## 2. Compiled Query Lookup and Cache-Bypass Ablation

In all 12 lookup packing cells, `CompiledIndex` held the exact same selected proofs as the original packed `CertificateIndex` while using **9,767–11,975 bytes** versus **32,422–98,300 bytes** ([packing.csv](measured/packing.csv); no budget-trimmed fallback was needed). Removing per-query JSON certificate decoding cut pruning work from **2.12–4.83 ms** (`original`) to **0.79–0.86 ms** (`compiled_same_proofs`), matching the `ordinary` adapter's **0.85–0.88 ms** ([lookup_summary.csv](measured/lookup_summary.csv)).

Mean per-query latency across seeds 71, 103, and 211 at 1,000,000 rows:

| Budget | Read condition | `ordinary` (ms) | `original` (ms) | `compiled_same_proofs` (ms) | Pruning % |
|---:|---|---:|---:|---:|---:|
| 32,768 | cached | 8.597 | 8.246 | 7.025 | 42.98 |
| 32,768 | `cache_bypass_requested` | 8.674 | 8.361 | 6.984 | 42.98 |
| 98,304 | cached | 8.993 | 10.389 | 6.424 | 64.25 |
| 98,304 | `cache_bypass_requested` | 8.875 | 10.082 | 6.399 | 64.25 |

`F_NOCACHE` was requested before reader initialization on macOS; it is an OS cache-bypass hint rather than proof of physical cold disk traffic, and latencies remained close to the cached runs on these ~1.8 MB Parquet files.

In the separate **interleaved native DuckDB lookup control** (cached, [native_summary.csv](measured/native_summary.csv)), mean 1,000,000-row query latency was:
- **98,304 bytes** (64.25% pruning): `compiled_same_proofs` **7.197 ms**, `native_duckdb` **7.193 ms**, `ordinary_adapter` **10.797 ms**, `original` **11.110 ms**.
- **32,768 bytes** (42.98% pruning): `compiled_same_proofs` **8.245 ms**, `native_duckdb` **6.999 ms**, `ordinary_adapter` **10.596 ms**, `original` **9.812 ms**.

Compiled lookup eliminates the certificate-decoding regression that made `original` slower than `ordinary_adapter` and reaches parity with `native_duckdb` at the larger 98,304-byte budget.

## 3. Adaptive Matrix and Primary-Cell Ablations

On the prespecified primary cell (**1,000,000 correlated rows, seed 71, 98,304-byte budget**, mean of 3 repetitions, [adaptive_summary.csv](measured/adaptive_summary.csv)):

| Variant | Total (s) | Refresh (s) | Refreshes / skipped | Verified / reused pairs | Post-shift pruning % | Recovery (queries) | Resident / charged peak (B) |
|---|---:|---:|---|---:|---:|---:|---:|
| `ordinary` | 3.766 | 0.000 | 0 / 0 | 0 / 0 | 0.00 | — | 0 / 0 |
| `original_static` | 4.651 | 0.000 | 0 / 0 | 0 / 0 | 0.00 | — | 98,029 / 98,029 |
| `original_periodic` | 25.841 | 21.592 | 19 / 0 | 22,600 / 0 | 54.51 | 60 | 98,029 / 98,029 |
| `prepared` | 23.951 | 19.714 | 19 / 0 | 22,600 / 0 | 53.99 | 60 | 97,760 / 98,272 |
| `lookup_only` | 22.530 | 19.792 | 19 / 0 | 22,600 / 0 | 53.77 | 60 | 12,366 / 12,878 |
| `cache_only` | 5.464 | 1.279 | 19 / 0 | 1,200 / 21,400 | 41.02 | 100 | 97,645 / 98,157 |
| `cache_lookup` | 4.166 | 1.261 | 19 / 0 | 1,200 / 21,400 | 41.02 | 100 | 32,877 / 33,389 |
| `full` | 4.174 | 1.170 | 12 / 7 | 1,200 / 13,300 | 32.23 | 140 | 34,660 / 35,172 |

The primary ablation isolates three clear effects:

1. **Proof reuse dominates refresh speedup; compiled lookup removes query-time overhead.** Hoisting preparation (`prepared`) and adding compiled lookup alone (`lookup_only`) left refresh time near 19.7–19.8 s because uncached native verification of 22,600 pairs still dominated. Caching `(path, version, region)` group bitmaps (`cache_only`) cut verified pairs from 22,600 to 1,200 and refresh time by **16.9×** (`21.592 s → 1.279 s`). Combining reuse with compiled lookup (`cache_lookup`) lowered total 400-query time to **4.166 s** (vs. **25.841 s** for `original_periodic`).
2. **Budgeted cache accounting and trigger deferrals reduce pruning.** Because `cache_only` and `cache_lookup` charge the bounded proof cache (~21,259 B peak) and metadata reserve (512 B) against the 98,304-byte budget—and `pack()` still packs using original encoded certificate costs against the remaining budget—they selected 203 proofs after the shift versus 262 for `original_periodic`, lowering post-shift pruning from **54.51%** to **41.02%**. In `full`, the automatic trigger skipped 7 epochs (`stable_workload` at queries 81, 161, 341, and four consecutive `payback_deferred` skips at queries 241, 261, 281, 301 right after the shift at query 201 until the 4-epoch probe limit triggered at query 321, [decisions.csv](measured/decisions.csv)). That reduced post-shift pruning from **41.02%** (`cache_lookup`) to **32.23%** (`full`) and slowed recovery from **100** to **140** queries, with virtually identical wall time (**4.174 s** vs. **4.166 s**). Trigger gating is therefore retained as a configurable option (`triggers=True`/`False`) rather than an unconditional improvement.
3. **Full grid and native DuckDB comparison.** Across all correlated grid cells ([RESULTS.md](measured/RESULTS.md)), `full` cut 400-query wall time from **25.27–25.84 s** to **4.15–5.20 s** at 1,000,000 rows and from **7.64–8.26 s** to **2.81–3.20 s** at 100,000 rows. At 100,000 rows and 98,304 bytes, `full` outperformed the `ordinary` adapter (**2.843 s** vs. **3.012 s** for seed 71; **2.812 s** vs. **3.007 s** for seed 103). On the 1,000,000-row random-data control, `full` skipped 17 of 19 empty rebuilds, cutting refresh time from **1.072 s** to **0.085 s** (`4.848 s → 3.866 s` vs. **3.769 s** for `ordinary`). However, on 1,000,000 correlated rows, `full` (**4.174 s** at 98,304 B; **5.129 s** at 32,768 B) remained slower than `ordinary` (**3.766 s** / **3.675 s**), and in the **interleaved native DuckDB adaptive control** ([native_summary.csv](measured/native_summary.csv)) `native_duckdb` completed the primary 400-query stream in **2.928 s** versus **4.414 s** for `ordinary_adapter`, **4.655 s** for `full`, and **26.218 s** for `original_periodic`.

## 4. Artifacts and Reproducibility

- Protocol and commands: [PROTOCOL.md](PROTOCOL.md)
- Archived selector-phase script (matching `manifest-selectors.json`): [selector-run-source.py](selector-run-source.py)
- Summary markdown, validation, and manifests: [RESULTS.md](measured/RESULTS.md), [validation.json](measured/validation.json), [manifest-selectors.json](measured/manifest-selectors.json), [manifest-lookup.json](measured/manifest-lookup.json), [manifest-adaptive.json](measured/manifest-adaptive.json), [manifest-native.json](measured/manifest-native.json), [tests.txt](measured/tests.txt)
- Raw and summary CSVs: [selector_summary.csv](measured/selector_summary.csv), [evaluation_split.csv](measured/evaluation_split.csv), [generator_diagnostics.csv](measured/generator_diagnostics.csv), [exact.csv](measured/exact.csv), [packing.csv](measured/packing.csv), [lookup_summary.csv](measured/lookup_summary.csv), [adaptive_summary.csv](measured/adaptive_summary.csv), [adaptive_totals.csv](measured/adaptive_totals.csv), [adaptive_blocks.csv](measured/adaptive_blocks.csv), [native_summary.csv](measured/native_summary.csv), [builds.csv](measured/builds.csv), [decisions.csv](measured/decisions.csv)
- Plots: [selector_diversity.png](measured/selector_diversity.png), [exact_quality.png](measured/exact_quality.png), [lookup_latency.png](measured/lookup_latency.png), [adaptive_ablations.png](measured/adaptive_ablations.png), [adaptive_grid.png](measured/adaptive_grid.png), [native_control.png](measured/native_control.png)

![Selector diversity](measured/selector_diversity.png)

![Exact quality](measured/exact_quality.png)

![Lookup latency](measured/lookup_latency.png)

![Adaptive ablations](measured/adaptive_ablations.png)

![Adaptive grid](measured/adaptive_grid.png)

![Native control](measured/native_control.png)
