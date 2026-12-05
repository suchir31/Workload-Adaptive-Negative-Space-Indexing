# Adaptive rerun measured tables

52,800 query executions across all three stages matched native DuckDB; all charged-state checks passed.

| Stage | Policy | Total s | Refresh s | Post-shift pruning % | Recovery queries (three repetitions) |
|---|---|---:|---:|---:|---|
| historical | original_static | 4.651 | 0.000 | 0.00 | NA,NA,NA |
| historical | original_periodic | 25.841 | 21.592 | 54.51 | 60,60,60 |
| historical | cache_lookup | 4.166 | 1.261 | 41.02 | 100,100,100 |
| historical | full | 4.174 | 1.170 | 32.23 | 140,140,140 |
| as-found-primary | original_static | 3.983 | 0.000 | 0.00 | NA,NA,NA |
| as-found-primary | original_periodic | 5.369 | 1.814 | 54.51 | 60,60,60 |
| as-found-primary | cache_lookup | 13.537 | 11.124 | 70.80 | 60,60,60 |
| as-found-primary | full | 3.268 | 0.637 | 40.00 | 120,120,120 |
| packing-only-primary | original_static | 4.005 | 0.000 | 0.00 | NA,NA,NA |
| packing-only-primary | original_periodic | 5.366 | 1.794 | 54.51 | 60,60,60 |
| packing-only-primary | cache_lookup | 2.702 | 0.312 | 70.80 | 60,60,60 |
| packing-only-primary | full | 2.509 | 0.097 | 67.20 | 120,120,120 |
| final-grid | original_static | 4.002 | 0.000 | 0.00 | NA,NA,NA |
| final-grid | original_periodic | 5.368 | 1.793 | 54.51 | 60,60,60 |
| final-grid | cache_lookup | 2.701 | 0.309 | 70.80 | 60,60,60 |
| final-grid | full | 2.499 | 0.095 | 67.20 | 120,120,120 |

Recovery: first post-shift 20-query bin reaching 90% of that variant’s pre-shift mean (queries 101–200), also reaching it in the following bin. Confirmation takes another 20 queries. NA denotes no target or no recovery, not zero queries. Initial training is excluded equally and reported separately.

Historical timings are not paired with current timings: the original-periodic control changed materially. Use the contemporaneous controls and retained as-found/packing-only runs when attributing improvements.
