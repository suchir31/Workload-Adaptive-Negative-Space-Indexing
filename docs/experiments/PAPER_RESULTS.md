# Where each number in the final paper comes from

This file maps each section of the final report (*CertSkip: Workload-Adaptive
Negative-Space Indexing for Parquet*, December 2026) to the committed file that
holds its measurements. Paths are relative to `docs/experiments/`.

`results/` and `data/` stay git-ignored. The result sets the paper relies on are
copied here unchanged.

| Paper section | Numbers | Source |
|---|---|---|
| V. Selection quality (Fig. 3) | 99.61% / 89.99% mean, 94.19% min, 24 exact instances; 13 wins / 59 ties / 0 losses over 72 configurations | `modified-greedy/measured/exact.csv`, `modified-greedy/measured/cells.csv`, `modified-greedy/REPORT.md` |
| V. Selection scalability (x86) | preparation 296 ms → 35.14 s (`phase3_prepare_cold_ms`); packing 1.24 ms (40 regions, 32 KiB) → 288.50 ms (2,560 regions, 1 MiB) (`phase3_pack_ms`) | `x86-madhurya/selection-scalability-final/selection_scalability.csv` |
| VI. Adaptive maintenance | 22,600 → 1,200 verification calls; 21.592 → 1.279 s refresh; 13.537 → 2.640 s; 70.8% | `optimization/measured/adaptive_totals.csv`, `optimization/FINDINGS.md`, `optimization/BEFORE_AFTER.md`, `final/REPORT.md` |
| VIII-A. Soundness fuzz, Table II | 1,000,000 cases, 1,745,516 skips, 280,864 certificate skips, 0 wrong; ablation | `soundness-fuzz/measured/summary.json`, `soundness-fuzz/measured/mutants.csv`, `soundness-fuzz/REPORT.md` |
| VIII-B. Table III | file-change scenarios, 20 refresh trials, 4.7–9.4 ms | `fault-tests/measured/`, `fault-tests/REPORT.md` |
| IX. Table IV, Fig. 4 | NYC p50/p95, 85.25% pruning, 7,752 / 18,206 bytes, 2.143–2.224× | `final-nyc/measured/summary.csv`, `final-nyc/measured/repetitions.csv`, `final-nyc/measured/FINDINGS.md`, `final-nyc/analysis/REPORT.md`, `final-nyc/analysis/coverage_speedup.csv` |
| IX-A. Build and break-even | 87.859 ms build, 5.311 ms/query, break-even 16–18 and 38–40 queries, 79.444 ms at 32 KiB | `final-nyc/analysis/REPORT.md`, `final-nyc/analysis/break_even.csv` |
| IX-B. Tables V and VI | 74.71% / 78.86% post-shift pruning; 4.862 / 3.460 / 3.761 / 2.823 s; 44,752 bytes | `final-nyc/measured/FINDINGS.md`, `final-nyc/measured/summary.csv`, `final-nyc/analysis/REPORT.md` |
| IX-C. Table VII (TPC-H) | 282.84 / 283.45 / 240.05 ms etc. | `tpch/measured/summary.csv`, `tpch/REPORT.md` |
| X. Table VIII, ARM columns; Fig. 5 | 0.187 … 36.303 ms | `performance/REPORT.md` |
| X. Table VIII, x86 columns; uncovered pairs | 1.192 … 129.939 ms; 3.297/2.999 … 105.487/94.400 ms | `x86-madhurya/performance-synthetic-final/summary.csv` (`combined` and `duckdb_session` rows) |
| X-A. Table IX (ARM ablation) | 3.733 … 2.827 ms | `performance/REPORT.md` |
| X-A. x86 bypass and shift replication | 55.757 ms bypass only; 28.033 vs 44.130 s, 0.488 s refresh, 2 refreshes, 72.62% | `x86-madhurya/performance-synthetic-final/summary.csv`, `x86-madhurya/integration-shift-synthetic-final/summary.csv` (`synth_500MB`, `integrated` / `integrated_off`) |
| X-A. ARM 1M-row shift | 0.417 vs 0.668 s | `freeze/REPORT.md` |
| X-B. Table X (cold cache) | 38.5 … 413 ms | `cold-cache/measured/`, `cold-cache/REPORT.md` |
| X-C. Why x86 is slower | 2.1–2.8×, 53 / 127 ms recovered, 2.7–4.8× | `engine-isolation/REPORT.md`, `engine-isolation/x86-inputs/` |
| XI. Table XI (budget sweep) | 8 / 32 / 96 KiB pruning, compiled bytes | `x86-madhurya/pruning_vs_memory_budget.csv`, `x86-madhurya/phase-d-*/phase_d_builds.csv` |
| XI. Table XII (row-group study) | 466.9 … 512.4 MB; 63.77 … 34.47 ms (median of 40 cached queries); 80–80.45% | `x86-madhurya/row-group-study/` (`queries.csv`, `builds.csv`, `manifest.json`) |
| XI. Cache-hint reads | 51.2 / 14.1 / 11.7 / 11.9% | `x86-madhurya/phase-d-fixed-budget/phase_d_io.csv`: mean `logical_read_bytes`, `phase3_native_nocache` vs `phase3_noindex_nocache` |
| XII. Validation | 106 tests, 20,800 matching results | `final-nyc/measured/tests.txt`, `final-nyc/measured/manifest.json` (the suite has since grown to 126 tests) |

## Folders added in this commit

- `final-nyc/measured/` is a copy of `results/final-nyc-taxi/`, produced by
  `examples/final_nyc_taxi.py` and `examples/final_nyc_report.py`.
- `final-nyc/analysis/` is a copy of `results/final-research-analysis/`, produced by
  `examples/final_research_analysis.py`.
- `x86-madhurya/` holds Koneti Madhurya's independent x86 runs (Intel i7-1165G7,
  WSL2 Ubuntu), as delivered on 2026-12-05. Its manifests record her original paths.
- `comparative/` is a copy of `comparative/results/`, produced by `comparative/run.py`
  and `comparative/analyze.py`, plus the rendered tables, `APPROACH.md` and the
  approach diagram from `certskip_comparative_results.zip`.
