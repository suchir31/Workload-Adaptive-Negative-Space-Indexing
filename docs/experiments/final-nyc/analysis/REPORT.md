# Final research evaluation enhancement

Offline analysis only. No benchmarks rerun, no optimization, no changes to core or source measurements. Primary Mac synthetic execution study and final NYC sessions are analyzed separately; no WSL2 measurements are included. All values derive from recorded query/build CSVs.

## Method and definitions

Five repetitions per configuration. NYC has 40 stationary or 400 shift queries per repetition; synthetic has eight. Matching query IDs and repetition IDs are paired within their original configuration. Synthetic combined/coverage is compared with combined/no_coverage on the same queries for the same-engine control; their build is measured once per dataset. NYC has a separate build per repetition. No unrelated build timings are substituted.

Latency tables use pooled query medians. Mean savings = mean baseline minus mean indexed latency; median latency difference = difference of their pooled medians. The median of paired per-query differences is a separate quantity in CSV. Estimated break-even = ceiling(build / positive saving), with mean build for aggregate estimates. Nonpositive savings produce no finite estimate. Actual crossings use cumulative measured sequences plus initial build. First crossing and sustained crossing (stays ahead through the observed horizon) are both retained. Repetitions are never concatenated. Aggregate crossings use the mean matched sequence and are not individual observed runs.

Adaptive query wall times already include synchronous refresh. Refresh is reported but never added again. Initial build is added exactly once. Query p25/p75 use linear quantiles; SD is sample SD. Source p95 conventions are preserved: NYC floor(0.95×(n−1)); synthetic rounded rank. Charts center on median of five repetition medians, with observed min–max error bars. These are not confidence intervals. Query variability includes workload heterogeneity; repetitions share a machine/cache and are not independent datasets.

## 1. Construction and break-even

### NYC high coverage, static certificates

| KiB | Baseline | Mean build ms | Mean saving ms | Difference of medians ms | Estimated queries (mean / median) | First crossing, five runs | Sustained crossing, five runs |
|---:|---|---:|---:|---:|---|---|---|
| 32 | disabled | 79.444 | 5.603 | 5.687 | 15 / 14 | [13, 16, 17, 14, 15] | [13, 16, 17, 14, 15] |
| 32 | duckdb | 79.444 | 2.733 | 2.854 | 30 / 28 | [12, 33, 36, 35, 34] | [12, 33, 36, 35, 34] |
| 96 | disabled | 87.859 | 5.311 | 5.584 | 17 / 16 | [16, 17, 18, 17, 16] | [16, 17, 18, 17, 16] |
| 96 | duckdb | 87.859 | 2.110 | 2.824 | 42 / 32 | [None, 39, 38, None, 40] | [None, 39, 38, None, 40] |

**Correction to the preliminary estimate:** the matching high-coverage build averages 87.859 ms, not approximately 84 ms. This produces a median-difference estimate of 32 queries against DuckDB, rather than 30, and a mean-savings estimate of 42. The five actual crossings above are the stronger evidence: not all 40-query runs amortize. Initial-build samples from partial or shift configurations must not replace the high-coverage samples.

### NYC all workloads: build-inclusive totals and amortization

Mean of five matched sequences; a reported mean-sequence crossing does not imply every run crossed. Per-run crossings and final net savings are in `break_even.csv`.

| KiB | Workload | Variant | Baseline | Indexed + build s | Baseline s | Mean-sequence first / sustained crossing |
|---:|---|---|---|---:|---:|---|
| 32 | high | adaptive | duckdb | 0.385 | 0.323 | No break-even observed. |
| 32 | high | adaptive | disabled | 0.385 | 0.438 | 15 / 31 |
| 32 | high | static | duckdb | 0.293 | 0.323 | 30 / 30 |
| 32 | high | static | disabled | 0.293 | 0.438 | 15 / 15 |
| 96 | partial | adaptive | duckdb | 1.103 | 1.514 | 4 / 4 |
| 96 | partial | adaptive | disabled | 1.103 | 1.105 | 18 / 39 |
| 96 | partial | static | duckdb | 1.027 | 1.514 | 4 / 4 |
| 96 | partial | static | disabled | 1.027 | 1.105 | 18 / 18 |
| 32 | shift | adaptive | duckdb | 2.870 | 3.217 | 104 / 260 |
| 32 | shift | adaptive | disabled | 2.870 | 4.509 | 15 / 32 |
| 32 | shift | static | duckdb | 3.469 | 3.217 | 41 / None |
| 32 | shift | static | disabled | 3.469 | 4.509 | 16 / 16 |
| 32 | zero | adaptive | duckdb | 1.724 | 2.290 | 6 / 6 |
| 32 | zero | adaptive | disabled | 1.724 | 1.599 | No break-even observed. |
| 32 | zero | static | duckdb | 1.713 | 2.290 | 4 / 4 |
| 32 | zero | static | disabled | 1.713 | 1.599 | No break-even observed. |
| 96 | shift | adaptive | duckdb | 2.823 | 3.460 | 77 / 77 |
| 96 | shift | adaptive | disabled | 2.823 | 4.862 | 15 / 31 |
| 96 | shift | static | duckdb | 3.761 | 3.460 | 40 / None |
| 96 | shift | static | disabled | 3.761 | 4.862 | 15 / 15 |
| 96 | high | adaptive | duckdb | 0.379 | 0.301 | No break-even observed. |
| 96 | high | adaptive | disabled | 0.379 | 0.429 | 16 / 33 |
| 96 | high | static | duckdb | 0.304 | 0.301 | No break-even observed. |
| 96 | high | static | disabled | 0.304 | 0.429 | 17 / 17 |
| 96 | zero | adaptive | duckdb | 1.761 | 2.431 | 6 / 6 |
| 96 | zero | adaptive | disabled | 1.761 | 1.633 | No break-even observed. |
| 96 | zero | static | duckdb | 1.730 | 2.431 | 6 / 6 |
| 96 | zero | static | disabled | 1.730 | 1.633 | No break-even observed. |
| 32 | partial | adaptive | duckdb | 1.135 | 1.540 | 10 / 10 |
| 32 | partial | adaptive | disabled | 1.135 | 1.094 | No break-even observed. |
| 32 | partial | static | duckdb | 1.069 | 1.540 | 10 / 10 |
| 32 | partial | static | disabled | 1.069 | 1.094 | 29 / 35 |

### Synthetic execution study (separate historical stage)

| Dataset | Baseline | Build ms (one sample) | Mean / median estimated queries | First crossing within 8-query mean sequence |
|---|---|---:|---|---|
| synth_10MB | duckdb_session (coverage) | 6.524 | 6 / 7 | 6 |
| synth_10MB | combined (no_coverage) | 6.524 | 16 / 19 | No break-even observed. |
| synth_100MB | duckdb_session (coverage) | 40.470 | 12 / 12 | No break-even observed. |
| synth_100MB | combined (no_coverage) | 40.470 | 24 / 24 | No break-even observed. |
| synth_500MB | duckdb_session (coverage) | 182.199 | 19 / 20 | No break-even observed. |
| synth_500MB | combined (no_coverage) | 182.199 | 15 / 17 | No break-even observed. |
| synth_1GB | duckdb_session (coverage) | 486.584 | 35 / 37 | No break-even observed. |
| synth_1GB | combined (no_coverage) | 486.584 | 27 / 28 | No break-even observed. |

## 2. Certificate pruning and same-engine benefit

| KiB | Workload | Certificate pruning % | Same-engine p50 speedup | p50 reduction % (negative = overhead) | Mean saving ms | Median latency difference ms | p95 saving ms | Repetition speedup range |
|---:|---|---:|---:|---:|---:|---:|---:|---|
| 32 | high | 85.25 | 2.175× | 54.03 | 5.603 | 5.687 | 5.526 | 2.137–2.251× |
| 96 | partial | 42.96 | 0.990× | -1.03 | 4.040 | -0.345 | 0.977 | 0.873–1.416× |
| 32 | shift | 42.95 | 1.160× | 13.78 | 2.804 | 1.493 | 1.121 | 1.112–1.125× |
| 32 | zero | 0.00 | 0.997× | -0.29 | -0.788 | -0.112 | -0.988 | 0.955–1.019× |
| 96 | shift | 42.95 | 1.151× | 13.16 | 2.962 | 1.442 | 0.056 | 1.091–1.130× |
| 96 | high | 85.25 | 2.191× | 54.36 | 5.311 | 5.584 | 4.627 | 2.143–2.224× |
| 96 | zero | 0.00 | 0.985× | -1.50 | -0.403 | -0.583 | -1.755 | 0.981–1.014× |
| 32 | partial | 42.96 | 0.994× | -0.57 | 2.636 | -0.189 | 5.733 | 0.932–1.589× |

The scatter uses actual certificate row-group pruning, not a workload-coverage label. Zero, partial and high also differ in selectivity, output size and composition; three conditions cannot establish an exact pruning threshold. Partial is a 50/50 mixture of cheap and expensive queries, so its median is especially unstable and can disagree with mean or total-runtime findings.

## 3. Variability and consistency

Full mean, median, p25, p75, IQR, p95, query SD and repetition-median range/SD are in `latency_variability.csv`. `per_repetition.csv` gives matching-run ratios of medians, total-time speedups and medians of matched per-query speedups. These are distinct statistics.

| Stage / dataset | Condition | Variant | KiB | Pooled median ms | Five-run median min–max ms | Run median speedup vs native min–max |
|---|---|---|---:|---:|---|---|
| nyc_final / nyc_taxi | partial | adaptive | 96 | 34.561 | 33.370–38.413 | 0.742–0.889× |
| nyc_final / nyc_taxi | partial | static | 96 | 33.955 | 21.452–34.963 | 0.849–1.213× |
| nyc_final / nyc_taxi | partial | disabled | 96 | 33.610 | 23.477–39.653 | 0.731–1.109× |
| nyc_final / nyc_taxi | partial | duckdb | 96 | 27.578 | 25.979–29.675 | 1.000–1.000× |
| nyc_final / nyc_taxi | shift | adaptive | 96 | 5.102 | 4.471–6.026 | 1.518–1.642× |
| nyc_final / nyc_taxi | shift | static | 96 | 9.516 | 8.671–11.768 | 0.778–0.834× |
| nyc_final / nyc_taxi | shift | disabled | 96 | 10.958 | 9.799–13.197 | 0.695–0.765× |
| nyc_final / nyc_taxi | shift | duckdb | 96 | 7.951 | 7.177–9.174 | 1.000–1.000× |
| nyc_final / nyc_taxi | high | adaptive | 96 | 4.839 | 4.261–5.151 | 1.529–1.632× |
| nyc_final / nyc_taxi | high | static | 96 | 4.687 | 4.290–5.212 | 1.510–1.621× |
| nyc_final / nyc_taxi | high | disabled | 96 | 10.272 | 9.351–11.218 | 0.702–0.746× |
| nyc_final / nyc_taxi | high | duckdb | 96 | 7.511 | 6.953–7.873 | 1.000–1.000× |
| nyc_final / nyc_taxi | zero | adaptive | 96 | 39.603 | 35.751–42.207 | 1.204–1.538× |
| nyc_final / nyc_taxi | zero | static | 96 | 39.337 | 35.687–42.900 | 1.243–1.512× |
| nyc_final / nyc_taxi | zero | disabled | 96 | 38.754 | 35.741–42.820 | 1.232–1.506× |
| nyc_final / nyc_taxi | zero | duckdb | 96 | 52.576 | 44.558–63.635 | 1.000–1.000× |
| mac_execution_study / synth_10MB | coverage | combined | 96 | 0.187 | 0.176–0.219 | 4.509–8.109× |
| mac_execution_study / synth_10MB | no_coverage | combined | 96 | 0.535 | 0.516–0.539 | 1.690–2.650× |
| mac_execution_study / synth_100MB | coverage | combined | 96 | 2.165 | 2.029–2.396 | 2.366–2.896× |
| mac_execution_study / synth_100MB | no_coverage | combined | 96 | 3.906 | 3.626–4.178 | 1.262–1.536× |
| mac_execution_study / synth_500MB | coverage | combined | 96 | 10.938 | 10.809–11.272 | 1.751–2.125× |
| mac_execution_study / synth_500MB | no_coverage | combined | 96 | 22.081 | 21.751–22.563 | 0.880–0.948× |
| mac_execution_study / synth_1GB | coverage | combined | 96 | 22.996 | 22.121–24.265 | 1.461–1.832× |
| mac_execution_study / synth_1GB | no_coverage | combined | 96 | 40.896 | 40.608–43.753 | 0.827–0.939× |

All 20 synthetic covered dataset/repetition comparisons have p50 speedup above 1× (minimum 1.461×). Conversely, all 10 no-coverage comparisons at 500 MB and 1 GB are slower than native DuckDB (range 0.827–0.948×). These are repeated-run observations, not confidence bounds.

## 4. NYC tail latency (96 KiB; both budgets in CSV)

| Workload | Variant | p50 ms | p95 ms | p95 speedup vs DuckDB | p95 speedup vs disabled | Tail reduction vs disabled % |
|---|---|---:|---:|---:|---:|---:|
| partial | adaptive | 34.561 | 55.083 | 1.858× | 0.917× | -9.04 |
| partial | static | 33.955 | 49.540 | 2.066× | 1.020× | 1.93 |
| partial | disabled | 33.610 | 50.517 | 2.026× | 1.000× | 0.00 |
| partial | duckdb | 27.578 | 102.346 | 1.000× | 0.494× | -102.60 |
| shift | adaptive | 5.102 | 12.487 | 1.003× | 1.424× | 29.76 |
| shift | static | 9.516 | 17.723 | 0.706× | 1.003× | 0.31 |
| shift | disabled | 10.958 | 17.778 | 0.704× | 1.000× | 0.00 |
| shift | duckdb | 7.951 | 12.521 | 1.000× | 1.420× | 29.57 |
| high | adaptive | 4.839 | 9.238 | 1.058× | 1.492× | 32.99 |
| high | static | 4.687 | 9.158 | 1.068× | 1.505× | 33.57 |
| high | disabled | 10.272 | 13.786 | 0.709× | 1.000× | 0.00 |
| high | duckdb | 7.511 | 9.777 | 1.000× | 1.410× | 29.08 |
| zero | adaptive | 39.603 | 56.551 | 1.828× | 0.930× | -7.57 |
| zero | static | 39.337 | 54.327 | 1.902× | 0.968× | -3.34 |
| zero | disabled | 38.754 | 52.571 | 1.966× | 1.000× | 0.00 |
| zero | duckdb | 52.576 | 103.353 | 1.000× | 0.509× | -96.60 |

## Interpretation, contradictions and limits

- Indexing gains must use the disabled-certificate baseline. A win against DuckDB alone can come from the execution path. Zero-coverage certificates have no pruning benefit and add build cost; partial/zero tail improvements against DuckDB primarily reflect the execution engine.
- A negative median saving does not prove a workload never amortizes: its mean or recorded cumulative saving can still be positive. Conversely, an extrapolated break-even beyond the recorded horizon is not an observed result. “No break-even observed.” refers to the finite recorded sequence, not a proof about all future workloads.
- Adaptive refresh can help after a shift but can hurt short mixed workloads. Build-inclusive costs and refresh-inclusive timings are necessary; no claim of universal superiority follows.
- Historical synthetic execution comparisons use an index-only 96 KiB budget and an independently charged reader pool, unlike the final NYC session budget. They must not be interpreted as identical memory-accounting configurations.
- Synthetic construction was measured once and each repetition has only eight queries. There is no construction variability estimate or observed long-horizon synthetic amortization. The archived docs copy lacks raw queries, but the original results directory contains them.
- Warm-cache measurements from one Mac; no WSL2 numbers mixed in, no confidence intervals, no cold-storage or physical I/O claim. No new correctness execution was performed; recorded correctness flags and source-summary consistency were checked.
- Summary p50/p95 and NYC repetition medians/totals were verified against raw CSVs. Percentile conventions differ between historical scripts and are preserved explicitly, rather than silently changing the published tail figures.

## Reproduce

```bash
MPLCONFIGDIR=/tmp/certskip-mpl .venv/bin/python -m examples.final_research_analysis --output results/final-research-analysis-reproduction
```

The script refuses to overwrite an existing directory. PNG and vector PDF charts share the same data. Manifest records input/core hashes, configurations, definitions, missing data and source environments.
