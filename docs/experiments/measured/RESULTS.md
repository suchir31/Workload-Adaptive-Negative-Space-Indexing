# Measured experiment results

Completed in 4.32 minutes; 9,144 timed query executions verified against native DuckDB row multisets.

## Selector comparison

| Scenario | Budget bytes | Greedy pruning % | Independent pruning % | Greedy ms | Independent ms |
|---|---:|---:|---:|---:|---:|
| high_overlap | 34815 | 10.00 | 10.00 | 10.06 | 10.09 |
| high_overlap | 86929 | 43.33 | 43.33 | 10.54 | 10.55 |
| high_overlap | 173785 | 80.00 | 80.00 | 10.76 | 12.53 |
| low_overlap | 34687 | 1.96 | 1.96 | 10.31 | 10.35 |
| low_overlap | 86609 | 10.00 | 10.00 | 12.25 | 12.18 |
| low_overlap | 173145 | 27.71 | 27.71 | 14.92 | 14.90 |
| random | 42781 | 0.00 | 0.00 | 9.29 | 9.27 |
| random | 106843 | 0.00 | 0.00 | 9.18 | 9.15 |
| random | 213613 | 0.00 | 0.00 | 10.26 | 9.94 |

## Online adaptation

| Scenario | Static total s | Adaptive total s | Refresh s | Recovery queries (each repetition) |
|---|---:|---:|---:|---|
| high_overlap | 4.692 | 26.117 | 21.779 | 60, 60, 60 |
| low_overlap | 4.939 | 26.196 | 21.354 | 100, 100, 100 |
| random | 3.795 | 4.849 | 1.062 | N/A, N/A, N/A |

Recovery is the end of the first post-shift 20-query bin reaching 90% of the adaptive pre-shift mean over queries 101–200, sustained in the next bin. Confirmation requires another 20 queries. Zero pre-shift pruning has no meaningful recovery target.

## Small exact comparison

- high_overlap: 18 actual verified proofs; greedy/optimal 1.0000; greedy 0.028 ms; exhaustive 20.565 ms.
- low_overlap: 18 actual verified proofs; greedy/optimal 1.0000; greedy 0.021 ms; exhaustive 11.468 ms.
