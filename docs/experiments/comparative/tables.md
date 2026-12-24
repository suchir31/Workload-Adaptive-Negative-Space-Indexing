### Table 1 — Main comparison (96 KiB)

| Workload | Baseline | Actual index bytes | Row groups skipped % | Additional beyond min/max % | P50 ms | P95 ms | Build s | Correctness |
|---|---|---|---|---|---|---|---|---|
| high_overlap | Min/max zone maps | 0 | 0.0 | 0.0 | 2.00 | 2.24 | 0.000 | 0 mismatches / 0 wrong skips |
| high_overlap | Composite Bloom | 97,596 | 12.8 | 12.8 | 2.20 | 2.53 | 0.023 | 0 mismatches / 0 wrong skips |
| high_overlap | Grid occupancy | 312 | 80.0 | 80.0 | 0.71 | 0.80 | 0.812 | 0 mismatches / 0 wrong skips |
| high_overlap | Workload-indep. certificates | 56,144 | 72.8 | 72.8 | 0.69 | 2.04 | 5.804 | 0 mismatches / 0 wrong skips |
| high_overlap | Static CertSkip | 3,664 | 80.0 | 80.0 | 0.69 | 0.77 | 0.422 | 0 mismatches / 0 wrong skips |
| high_overlap | Adaptive CertSkip (no bypass) | 3,664 | 80.0 | 80.0 | 0.74 | 0.86 | 0.446 | 0 mismatches / 0 wrong skips |
| high_overlap | Native DuckDB | 0 | — | — | 2.72 | 3.02 | 0.000 | 0 mismatches / 0 wrong skips |
| high_overlap | Static CertSkip + bypass | 3,664 | 80.0 | 80.0 | 0.73 | 0.82 | 0.422 | 0 mismatches / 0 wrong skips |
| high_overlap | Adaptive CertSkip (all defaults) | 3,664 | 80.0 | 80.0 | 0.75 | 1.36 | 0.419 | 0 mismatches / 0 wrong skips |
| nyc_rare | Min/max zone maps | 0 | 0.4 | 0.0 | 7.45 | 10.45 | 0.000 | 0 mismatches / 0 wrong skips |
| nyc_rare | Composite Bloom | 98,076 | 60.7 | 60.4 | 4.45 | 7.43 | 0.080 | 0 mismatches / 0 wrong skips |
| nyc_rare | Grid occupancy | 32,844 | 62.0 | 61.7 | 3.66 | 7.30 | 2.001 | 0 mismatches / 0 wrong skips |
| nyc_rare | Workload-indep. certificates | 98,136 | 41.5 | 41.1 | 4.66 | 7.70 | 7.085 | 0 mismatches / 0 wrong skips |
| nyc_rare | Static CertSkip | 10,272 | 86.8 | 86.4 | 2.60 | 6.25 | 0.468 | 0 mismatches / 0 wrong skips |
| nyc_rare | Adaptive CertSkip (no bypass) | 15,184 | 89.6 | 89.2 | 3.90 | 7.53 | 0.192 | 0 mismatches / 0 wrong skips |
| nyc_rare | Native DuckDB | 0 | — | — | 6.62 | 8.25 | 0.000 | 0 mismatches / 0 wrong skips |
| nyc_rare | Static CertSkip + bypass | 10,272 | 86.8 | 86.4 | 2.66 | 6.31 | 0.468 | 0 mismatches / 0 wrong skips |
| nyc_rare | Adaptive CertSkip (all defaults) | 15,184 | 89.6 | 89.2 | 3.90 | 7.43 | 0.187 | 0 mismatches / 0 wrong skips |

### Table 2 — Memory efficiency

Adaptive CertSkip memory is its full charged state (index + proof cache + reader-footer pool + reserve); others are resident index bytes. Pruning per KiB uses pruning beyond min/max.

| Workload | Baseline | Budget KiB | Actual bytes | Pruning beyond min/max % | Pruning % per KiB | Compressed MB avoided / query |
|---|---|---|---|---|---|---|
| high_overlap | Composite Bloom | 16 | 16,084 | 0.0 | 0.00 | 0.00 |
| high_overlap | Composite Bloom | 32 | 32,116 | 0.0 | 0.00 | 0.00 |
| high_overlap | Composite Bloom | 64 | 64,876 | 0.0 | 0.00 | 0.00 |
| high_overlap | Composite Bloom | 96 | 97,596 | 12.8 | 0.13 | 0.24 |
| high_overlap | Composite Bloom | 128 | 130,988 | 37.6 | 0.29 | 0.70 |
| high_overlap | Composite Bloom | 256 | 261,916 | 80.0 | 0.31 | 1.48 |
| high_overlap | Grid occupancy | 16 | 312 | 80.0 | 262.56 | 1.48 |
| high_overlap | Grid occupancy | 32 | 312 | 80.0 | 262.56 | 1.48 |
| high_overlap | Grid occupancy | 64 | 312 | 80.0 | 262.56 | 1.48 |
| high_overlap | Grid occupancy | 96 | 312 | 80.0 | 262.56 | 1.48 |
| high_overlap | Grid occupancy | 128 | 312 | 80.0 | 262.56 | 1.48 |
| high_overlap | Grid occupancy | 256 | 312 | 80.0 | 262.56 | 1.48 |
| high_overlap | Workload-indep. certificates | 16 | 16,112 | 72.8 | 4.63 | 1.35 |
| high_overlap | Workload-indep. certificates | 32 | 32,208 | 72.8 | 2.31 | 1.35 |
| high_overlap | Workload-indep. certificates | 64 | 56,144 | 72.8 | 1.33 | 1.35 |
| high_overlap | Workload-indep. certificates | 96 | 56,144 | 72.8 | 1.33 | 1.35 |
| high_overlap | Workload-indep. certificates | 128 | 56,144 | 72.8 | 1.33 | 1.35 |
| high_overlap | Workload-indep. certificates | 256 | 56,144 | 72.8 | 1.33 | 1.35 |
| high_overlap | Static CertSkip | 16 | 3,664 | 80.0 | 22.36 | 1.48 |
| high_overlap | Static CertSkip | 32 | 3,664 | 80.0 | 22.36 | 1.48 |
| high_overlap | Static CertSkip | 64 | 3,664 | 80.0 | 22.36 | 1.48 |
| high_overlap | Static CertSkip | 96 | 3,664 | 80.0 | 22.36 | 1.48 |
| high_overlap | Static CertSkip | 128 | 3,664 | 80.0 | 22.36 | 1.48 |
| high_overlap | Static CertSkip | 256 | 3,664 | 80.0 | 22.36 | 1.48 |
| high_overlap | Adaptive CertSkip (no bypass) | 16 | 16,216 | 64.0 | 4.04 | 1.19 |
| high_overlap | Adaptive CertSkip (no bypass) | 32 | 22,113 | 80.0 | 3.70 | 1.48 |
| high_overlap | Adaptive CertSkip (no bypass) | 64 | 30,633 | 80.0 | 2.67 | 1.48 |
| high_overlap | Adaptive CertSkip (no bypass) | 96 | 56,500 | 80.0 | 1.45 | 1.48 |
| high_overlap | Adaptive CertSkip (no bypass) | 128 | 64,740 | 80.0 | 1.27 | 1.48 |
| high_overlap | Adaptive CertSkip (no bypass) | 256 | 95,788 | 80.0 | 0.86 | 1.48 |
| nyc_rare | Composite Bloom | 16 | 16,108 | 6.6 | 0.42 | 4.30 |
| nyc_rare | Composite Bloom | 32 | 32,532 | 26.7 | 0.84 | 16.82 |
| nyc_rare | Composite Bloom | 64 | 65,284 | 46.7 | 0.73 | 29.27 |
| nyc_rare | Composite Bloom | 96 | 98,076 | 60.4 | 0.63 | 37.59 |
| nyc_rare | Composite Bloom | 128 | 130,820 | 72.5 | 0.57 | 45.00 |
| nyc_rare | Composite Bloom | 256 | 261,892 | 83.9 | 0.33 | 52.26 |
| nyc_rare | Grid occupancy | 16 | 8,812 | 47.4 | 5.51 | 29.58 |
| nyc_rare | Grid occupancy | 32 | 8,812 | 47.4 | 5.51 | 29.58 |
| nyc_rare | Grid occupancy | 64 | 32,844 | 61.7 | 1.92 | 38.42 |
| nyc_rare | Grid occupancy | 96 | 32,844 | 61.7 | 1.92 | 38.42 |
| nyc_rare | Grid occupancy | 128 | 126,988 | 71.7 | 0.58 | 44.59 |
| nyc_rare | Grid occupancy | 256 | 126,988 | 71.7 | 0.58 | 44.59 |
| nyc_rare | Workload-indep. certificates | 16 | 15,896 | 0.0 | 0.00 | 0.23 |
| nyc_rare | Workload-indep. certificates | 32 | 32,400 | 26.4 | 0.83 | 16.52 |
| nyc_rare | Workload-indep. certificates | 64 | 65,408 | 26.4 | 0.41 | 16.52 |
| nyc_rare | Workload-indep. certificates | 96 | 98,136 | 41.1 | 0.43 | 25.62 |
| nyc_rare | Workload-indep. certificates | 128 | 130,840 | 47.1 | 0.37 | 29.39 |
| nyc_rare | Workload-indep. certificates | 256 | 261,704 | 47.1 | 0.18 | 29.39 |
| nyc_rare | Static CertSkip | 16 | 10,272 | 86.4 | 8.61 | 53.82 |
| nyc_rare | Static CertSkip | 32 | 10,272 | 86.4 | 8.61 | 53.82 |
| nyc_rare | Static CertSkip | 64 | 10,272 | 86.4 | 8.61 | 53.82 |
| nyc_rare | Static CertSkip | 96 | 10,272 | 86.4 | 8.61 | 53.82 |
| nyc_rare | Static CertSkip | 128 | 10,272 | 86.4 | 8.61 | 53.82 |
| nyc_rare | Static CertSkip | 256 | 10,272 | 86.4 | 8.61 | 53.82 |
| nyc_rare | Adaptive CertSkip (no bypass) | 16 | 16,494 | 54.8 | 3.40 | 34.18 |
| nyc_rare | Adaptive CertSkip (no bypass) | 32 | 31,634 | 89.2 | 2.89 | 55.57 |
| nyc_rare | Adaptive CertSkip (no bypass) | 64 | 39,058 | 89.2 | 2.34 | 55.57 |
| nyc_rare | Adaptive CertSkip (no bypass) | 96 | 47,306 | 89.2 | 1.93 | 55.57 |
| nyc_rare | Adaptive CertSkip (no bypass) | 128 | 50,369 | 89.2 | 1.81 | 55.57 |
| nyc_rare | Adaptive CertSkip (no bypass) | 256 | 78,287 | 89.2 | 1.17 | 55.57 |
| nyc_range | Composite Bloom | 16 | 16,108 | 0.0 | 0.00 | 0.00 |
| nyc_range | Composite Bloom | 32 | 32,532 | 0.0 | 0.00 | 0.00 |
| nyc_range | Composite Bloom | 64 | 65,284 | 0.4 | 0.01 | 0.23 |
| nyc_range | Composite Bloom | 96 | 98,076 | 4.0 | 0.04 | 2.49 |
| nyc_range | Composite Bloom | 128 | 130,820 | 6.1 | 0.05 | 3.81 |
| nyc_range | Composite Bloom | 256 | 261,892 | 46.3 | 0.18 | 28.64 |
| nyc_range | Grid occupancy | 16 | 8,812 | 42.7 | 4.96 | 26.48 |
| nyc_range | Grid occupancy | 32 | 8,812 | 42.7 | 4.96 | 26.48 |
| nyc_range | Grid occupancy | 64 | 32,844 | 57.8 | 1.80 | 35.83 |
| nyc_range | Grid occupancy | 96 | 32,844 | 57.8 | 1.80 | 35.83 |
| nyc_range | Grid occupancy | 128 | 126,988 | 59.0 | 0.48 | 36.61 |
| nyc_range | Grid occupancy | 256 | 126,988 | 59.0 | 0.48 | 36.61 |
| nyc_range | Workload-indep. certificates | 16 | 15,896 | 0.0 | 0.00 | 0.00 |
| nyc_range | Workload-indep. certificates | 32 | 32,400 | 15.3 | 0.48 | 9.50 |
| nyc_range | Workload-indep. certificates | 64 | 65,408 | 15.3 | 0.24 | 9.50 |
| nyc_range | Workload-indep. certificates | 96 | 98,136 | 24.9 | 0.26 | 15.44 |
| nyc_range | Workload-indep. certificates | 128 | 130,840 | 29.3 | 0.23 | 18.14 |
| nyc_range | Workload-indep. certificates | 256 | 261,704 | 29.3 | 0.11 | 18.14 |
| nyc_range | Static CertSkip | 16 | 9,656 | 58.6 | 6.21 | 36.32 |
| nyc_range | Static CertSkip | 32 | 9,656 | 58.6 | 6.21 | 36.32 |
| nyc_range | Static CertSkip | 64 | 9,656 | 58.6 | 6.21 | 36.32 |
| nyc_range | Static CertSkip | 96 | 9,656 | 58.6 | 6.21 | 36.32 |
| nyc_range | Static CertSkip | 128 | 9,656 | 58.6 | 6.21 | 36.32 |
| nyc_range | Static CertSkip | 256 | 9,656 | 58.6 | 6.21 | 36.32 |
| nyc_range | Adaptive CertSkip (no bypass) | 16 | 16,522 | 48.8 | 3.02 | 30.17 |
| nyc_range | Adaptive CertSkip (no bypass) | 32 | 29,138 | 67.4 | 2.37 | 41.81 |
| nyc_range | Adaptive CertSkip (no bypass) | 64 | 36,442 | 67.4 | 1.89 | 41.81 |
| nyc_range | Adaptive CertSkip (no bypass) | 96 | 44,034 | 67.4 | 1.57 | 41.81 |
| nyc_range | Adaptive CertSkip (no bypass) | 128 | 48,214 | 67.4 | 1.43 | 41.81 |
| nyc_range | Adaptive CertSkip (no bypass) | 256 | 80,186 | 67.4 | 0.86 | 41.81 |
| multi_range | Composite Bloom | 16 | 16,084 | 0.0 | 0.00 | 0.00 |
| multi_range | Composite Bloom | 32 | 32,116 | 8.8 | 0.28 | 0.16 |
| multi_range | Composite Bloom | 64 | 64,876 | 0.0 | 0.00 | 0.00 |
| multi_range | Composite Bloom | 96 | 97,596 | 7.2 | 0.08 | 0.13 |
| multi_range | Composite Bloom | 128 | 130,988 | 29.6 | 0.23 | 0.55 |
| multi_range | Composite Bloom | 256 | 261,916 | 44.8 | 0.18 | 0.83 |
| multi_range | Grid occupancy | 16 | 14,292 | 73.6 | 5.27 | 1.37 |
| multi_range | Grid occupancy | 32 | 14,292 | 73.6 | 5.27 | 1.37 |
| multi_range | Grid occupancy | 64 | 54,004 | 80.0 | 1.52 | 1.48 |
| multi_range | Grid occupancy | 96 | 54,004 | 80.0 | 1.52 | 1.48 |
| multi_range | Grid occupancy | 128 | 54,004 | 80.0 | 1.52 | 1.48 |
| multi_range | Grid occupancy | 256 | 129,280 | 80.0 | 0.63 | 1.49 |
| multi_range | Workload-indep. certificates | 16 | 16,112 | 44.8 | 2.85 | 0.83 |
| multi_range | Workload-indep. certificates | 32 | 32,208 | 44.8 | 1.42 | 0.83 |
| multi_range | Workload-indep. certificates | 64 | 56,144 | 44.8 | 0.82 | 0.83 |
| multi_range | Workload-indep. certificates | 96 | 56,144 | 44.8 | 0.82 | 0.83 |
| multi_range | Workload-indep. certificates | 128 | 56,144 | 44.8 | 0.82 | 0.83 |
| multi_range | Workload-indep. certificates | 256 | 56,144 | 44.8 | 0.82 | 0.83 |
| multi_range | Static CertSkip | 16 | 7,296 | 80.0 | 11.23 | 1.48 |
| multi_range | Static CertSkip | 32 | 7,296 | 80.0 | 11.23 | 1.48 |
| multi_range | Static CertSkip | 64 | 7,296 | 80.0 | 11.23 | 1.48 |
| multi_range | Static CertSkip | 96 | 7,296 | 80.0 | 11.23 | 1.48 |
| multi_range | Static CertSkip | 128 | 7,296 | 80.0 | 11.23 | 1.48 |
| multi_range | Static CertSkip | 256 | 7,296 | 80.0 | 11.23 | 1.48 |
| multi_range | Adaptive CertSkip (no bypass) | 16 | 15,925 | 0.0 | 0.00 | 0.00 |
| multi_range | Adaptive CertSkip (no bypass) | 32 | 29,125 | 69.6 | 2.45 | 1.29 |
| multi_range | Adaptive CertSkip (no bypass) | 64 | 36,541 | 69.6 | 1.95 | 1.29 |
| multi_range | Adaptive CertSkip (no bypass) | 96 | 62,952 | 69.6 | 1.13 | 1.29 |
| multi_range | Adaptive CertSkip (no bypass) | 128 | 70,912 | 69.6 | 1.01 | 1.29 |
| multi_range | Adaptive CertSkip (no bypass) | 256 | 103,144 | 69.6 | 0.69 | 1.29 |

### Table 3 — Workload sensitivity (row groups skipped %, 96 KiB)

| Baseline | high_overlap | low_overlap | independent_random | equality | multi_range | nyc_rare | nyc_frequent | nyc_mixed | nyc_range |
|---|---|---|---|---|---|---|---|---|---|
| Min/max zone maps | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.4 | 0.0 | 0.2 | 0.0 |
| Composite Bloom | 12.8 | 0.0 | 0.0 | 78.4 | 7.2 | 60.7 | 0.0 | 30.6 | 4.0 |
| Grid occupancy | 80.0 | 80.0 | 0.0 | 80.0 | 80.0 | 62.0 | 0.0 | 28.6 | 57.8 |
| Workload-indep. certificates | 72.8 | 80.0 | 0.0 | 80.0 | 44.8 | 41.5 | 0.0 | 18.3 | 24.9 |
| Static CertSkip | 80.0 | 80.0 | 0.0 | 80.0 | 80.0 | 86.8 | 0.0 | 43.4 | 58.6 |
| Adaptive CertSkip (no bypass) | 80.0 | 70.4 | 0.0 | 78.9 | 69.6 | 89.6 | 0.0 | 37.7 | 67.4 |

### Table 3b — P50 latency ms by workload (96 KiB)

| Baseline | high_overlap | low_overlap | independent_random | equality | multi_range | nyc_rare | nyc_frequent | nyc_mixed | nyc_range |
|---|---|---|---|---|---|---|---|---|---|
| Min/max zone maps | 2.00 | 1.98 | 2.17 | 1.79 | 2.59 | 7.45 | 31.93 | 21.10 | 15.06 |
| Composite Bloom | 2.20 | 2.16 | 2.32 | 0.53 | 2.68 | 4.45 | 32.22 | 19.08 | 14.84 |
| Grid occupancy | 0.71 | 0.71 | 2.21 | 0.66 | 1.00 | 3.66 | 32.15 | 19.07 | 8.55 |
| Workload-indep. certificates | 0.69 | 0.68 | 2.17 | 0.63 | 0.99 | 4.66 | 32.15 | 20.75 | 12.43 |
| Static CertSkip | 0.69 | 0.67 | 2.17 | 0.63 | 0.91 | 2.60 | 32.07 | 18.38 | 8.77 |
| Adaptive CertSkip (no bypass) | 0.74 | 0.75 | 2.24 | 0.67 | 1.00 | 3.90 | 33.66 | 32.22 | 10.50 |
| Native DuckDB | 2.72 | 2.69 | 3.80 | 2.18 | 3.46 | 6.62 | 43.58 | 25.15 | 13.27 |
| Static CertSkip + bypass | 0.73 | 0.73 | 2.23 | 0.67 | 0.97 | 2.66 | 32.41 | 19.24 | 8.96 |
| Adaptive CertSkip (all defaults) | 0.75 | 0.74 | 2.25 | 0.66 | 1.01 | 3.90 | 33.61 | 31.91 | 10.47 |

### Table 4 — Adaptability (high-overlap → low-overlap shift at query 200, 96 KiB)

| Baseline | Pre-shift pruning % | Immediate post-shift (201–220) % | Post-shift avg % | Recovery queries (per rep) | Refreshes | Refresh s | Total stream s |
|---|---|---|---|---|---|---|---|
| Min/max zone maps | 0.0 | 0.0 | 0.0 | NA,NA,NA | 0 | 0 | 0.784 |
| Composite Bloom | 12.8 | 0.0 | 0.0 | NA,NA,NA | 0 | 0 | 0.837 |
| Grid occupancy | 80.0 | 80.0 | 80.0 | 20,20,20 | 0 | 0 | 0.301 |
| Adaptive grid (re-tuned) | 80.0 | 80.0 | 80.0 | 20,20,20 | 20 | 14.904 | 15.226 |
| Workload-indep. certificates | 72.0 | 80.0 | 80.0 | 20,20,20 | 0 | 0 | 0.307 |
| Static CertSkip | 80.0 | 60.0 | 51.6 | NA,NA,NA | 0 | 0 | 0.361 |
| Adaptive CertSkip (no bypass) | 80.0 | 60.0 | 77.6 | 40,40,40 | 6 | 2.489 | 2.842 |
| Native DuckDB | — | — | — | — | — | — | 1.094 |
| Static CertSkip + bypass | 80.0 | 60.0 | 51.6 | NA,NA,NA | 0 | 0 | 0.399 |
| Adaptive CertSkip (all defaults) | 80.0 | 60.0 | 77.6 | 40,40,40 | 6 | 2.532 | 2.906 |

### Table 5 — Build-inclusive evaluation (100 queries, 96 KiB)

Query runtime already includes synchronous refreshes for adaptive variants (refresh is shown separately, not added twice). Break-even = ceil(build / mean per-query saving).

| Workload | Baseline | Build s | Query runtime s | of which refresh s | Total s | Break-even vs min/max (queries) | Break-even vs DuckDB (queries) |
|---|---|---|---|---|---|---|---|
| high_overlap | Min/max zone maps | 0.000 | 0.201 | 0.000 | 0.201 | — | — |
| high_overlap | Composite Bloom | 0.023 | 0.202 | 0.000 | 0.225 | never | 32 |
| high_overlap | Grid occupancy | 0.812 | 0.072 | 0.000 | 0.884 | 629 | 403 |
| high_overlap | Workload-indep. certificates | 5.804 | 0.082 | 0.000 | 5.886 | 4886 | 3035 |
| high_overlap | Static CertSkip | 0.422 | 0.069 | 0.000 | 0.491 | 320 | 207 |
| high_overlap | Adaptive CertSkip (no bypass) | 0.446 | 0.357 | 0.279 | 0.803 | never | never |
| high_overlap | Native DuckDB | 0.000 | 0.274 | 0.000 | 0.274 | — | — |
| high_overlap | Static CertSkip + bypass | 0.422 | 0.074 | 0.000 | 0.496 | 332 | 212 |
| high_overlap | Adaptive CertSkip (all defaults) | 0.419 | 0.357 | 0.276 | 0.776 | never | never |
| nyc_rare | Min/max zone maps | 0.000 | 0.773 | 0.000 | 0.773 | — | — |
| nyc_rare | Composite Bloom | 0.080 | 0.439 | 0.000 | 0.519 | 24 | 35 |
| nyc_rare | Grid occupancy | 2.001 | 0.432 | 0.000 | 2.433 | 587 | 844 |
| nyc_rare | Workload-indep. certificates | 7.085 | 0.542 | 0.000 | 7.627 | 3058 | 5557 |
| nyc_rare | Static CertSkip | 0.468 | 0.281 | 0.000 | 0.749 | 96 | 121 |
| nyc_rare | Adaptive CertSkip (no bypass) | 0.192 | 0.651 | 0.245 | 0.844 | 158 | 1096 |
| nyc_rare | Native DuckDB | 0.000 | 0.669 | 0.000 | 0.669 | — | — |
| nyc_rare | Static CertSkip + bypass | 0.468 | 0.288 | 0.000 | 0.757 | 97 | 124 |
| nyc_rare | Adaptive CertSkip (all defaults) | 0.187 | 0.637 | 0.226 | 0.824 | 138 | 585 |
| nyc_range | Min/max zone maps | 0.000 | 1.863 | 0.000 | 1.863 | — | — |
| nyc_range | Composite Bloom | 0.089 | 1.842 | 0.000 | 1.931 | 427 | never |
| nyc_range | Grid occupancy | 2.259 | 1.371 | 0.000 | 3.630 | 460 | 1379 |
| nyc_range | Workload-indep. certificates | 7.086 | 1.642 | 0.000 | 8.728 | 3206 | never |
| nyc_range | Static CertSkip | 0.362 | 1.352 | 0.000 | 1.714 | 71 | 198 |
| nyc_range | Adaptive CertSkip (no bypass) | 0.440 | 1.918 | 0.407 | 2.358 | never | never |
| nyc_range | Native DuckDB | 0.000 | 1.535 | 0.000 | 1.535 | — | — |
| nyc_range | Static CertSkip + bypass | 0.362 | 1.367 | 0.000 | 1.729 | 74 | 216 |
| nyc_range | Adaptive CertSkip (all defaults) | 0.389 | 1.913 | 0.401 | 2.303 | never | never |
| nyc_mixed | Min/max zone maps | 0.000 | 2.064 | 0.000 | 2.064 | — | — |
| nyc_mixed | Composite Bloom | 0.079 | 1.903 | 0.000 | 1.982 | 50 | 8 |
| nyc_mixed | Grid occupancy | 2.141 | 1.913 | 0.000 | 4.055 | 1423 | 215 |
| nyc_mixed | Workload-indep. certificates | 7.086 | 1.961 | 0.000 | 9.047 | 6906 | 745 |
| nyc_mixed | Static CertSkip | 0.190 | 1.823 | 0.000 | 2.013 | 80 | 18 |
| nyc_mixed | Adaptive CertSkip (no bypass) | 0.214 | 2.400 | 0.401 | 2.614 | never | 42 |
| nyc_mixed | Native DuckDB | 0.000 | 2.912 | 0.000 | 2.912 | — | — |
| nyc_mixed | Static CertSkip + bypass | 0.190 | 1.811 | 0.000 | 2.001 | 76 | 18 |
| nyc_mixed | Adaptive CertSkip (all defaults) | 0.204 | 2.370 | 0.382 | 2.574 | never | 38 |

### Scalability (synthetic 100 MB–1 GB, 96 KiB, 8 queries × 5)

| Dataset | Baseline | Index bytes | Pruning % | P50 ms | P95 ms | Build s | Mismatches |
|---|---|---|---|---|---|---|---|
| synth_100MB | Min/max zone maps | 0 | 0.0 | 13.26 | 30.60 | 0.00 | 0 |
| synth_100MB | Composite Bloom | 98,233 | 0.0 | 13.99 | 34.36 | 0.04 | 0 |
| synth_100MB | Grid occupancy | 244 | 80.0 | 7.11 | 17.57 | 1.05 | 0 |
| synth_100MB | Static CertSkip | 2,400 | 80.0 | 7.99 | 22.18 | 0.25 | 0 |
| synth_100MB | Native DuckDB | 0 | — | 16.49 | 47.78 | 0.00 | 0 |
| synth_100MB | Static CertSkip + bypass | 2,400 | 80.0 | 7.32 | 21.92 | 0.25 | 0 |
| synth_1GB | Min/max zone maps | 0 | 0.0 | 61.24 | 180.10 | 0.00 | 0 |
| synth_1GB | Composite Bloom | 97,533 | 0.0 | 68.14 | 355.99 | 0.40 | 0 |
| synth_1GB | Grid occupancy | 644 | 80.0 | 28.83 | 110.67 | 18.45 | 0 |
| synth_1GB | Static CertSkip | 4,976 | 80.0 | 31.48 | 178.61 | 5.48 | 0 |
| synth_1GB | Native DuckDB | 0 | — | 46.34 | 128.78 | 0.00 | 0 |
| synth_1GB | Static CertSkip + bypass | 4,976 | 80.0 | 29.19 | 115.88 | 5.48 | 0 |
| synth_500MB | Min/max zone maps | 0 | 0.0 | 41.37 | 187.87 | 0.00 | 0 |
| synth_500MB | Composite Bloom | 98,258 | 0.0 | 41.15 | 161.22 | 0.26 | 0 |
| synth_500MB | Grid occupancy | 344 | 80.0 | 20.53 | 69.09 | 7.56 | 0 |
| synth_500MB | Static CertSkip | 3,040 | 80.0 | 18.77 | 62.42 | 2.50 | 0 |
| synth_500MB | Native DuckDB | 0 | — | 33.40 | 115.37 | 0.00 | 0 |
| synth_500MB | Static CertSkip + bypass | 3,040 | 80.0 | 18.55 | 68.16 | 2.50 | 0 |
