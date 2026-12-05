# Optimization measurements

65,472 timed query results verified; every measured index/state fits its stated budget.

Selector cells: 72; greedy wins 13, ties 59, losses 0 on held-out estimated bytes avoided.

| Size | Data | Generator | Mean greedy minus independent pruning (pp) | Wins / ties / losses |
|---|---|---|---:|---|
| 100000 | correlated | queries | 2.590 | 3/6/0 |
| 100000 | correlated | merged | 2.528 | 3/6/0 |
| 100000 | independent | queries | 0.000 | 0/9/0 |
| 100000 | independent | merged | 0.014 | 1/8/0 |
| 1000000 | correlated | queries | 2.604 | 3/6/0 |
| 1000000 | correlated | merged | 2.528 | 3/6/0 |
| 1000000 | independent | queries | 0.000 | 0/9/0 |
| 1000000 | independent | merged | 0.000 | 0/9/0 |

Exact comparison: 24 distinct 18-proof instances, each repeated three times.
Greedy quality mean/min: 0.9961/0.9419; independent mean/min: 0.8999/0.7143.

## All adaptive cells (mean of three repetitions)

| Rows | Seed | Budget | Data | Variant | Total s | Refresh s | Post-shift pruning % |
|---:|---:|---:|---|---|---:|---:|---:|
| 100000 | 71 | 32768 | correlated | full | 3.103 | 0.248 | 11.19 |
| 100000 | 71 | 32768 | correlated | original_static | 3.393 | 0.000 | 0.00 |
| 100000 | 71 | 32768 | correlated | ordinary | 3.005 | 0.000 | 0.00 |
| 100000 | 71 | 32768 | correlated | original_periodic | 7.643 | 4.306 | 16.80 |
| 100000 | 71 | 98304 | correlated | full | 2.843 | 0.302 | 32.69 |
| 100000 | 71 | 98304 | correlated | original_static | 4.155 | 0.000 | 0.00 |
| 100000 | 71 | 98304 | correlated | ordinary | 3.012 | 0.000 | 0.00 |
| 100000 | 71 | 98304 | correlated | original_periodic | 8.205 | 4.327 | 54.95 |
| 100000 | 103 | 32768 | correlated | original_static | 3.452 | 0.000 | 0.00 |
| 100000 | 103 | 32768 | correlated | ordinary | 3.096 | 0.000 | 0.00 |
| 100000 | 103 | 32768 | correlated | full | 3.204 | 0.285 | 11.51 |
| 100000 | 103 | 32768 | correlated | original_periodic | 7.731 | 4.370 | 16.68 |
| 100000 | 103 | 98304 | correlated | original_static | 4.135 | 0.000 | 0.00 |
| 100000 | 103 | 98304 | correlated | ordinary | 3.007 | 0.000 | 0.00 |
| 100000 | 103 | 98304 | correlated | full | 2.812 | 0.269 | 26.29 |
| 100000 | 103 | 98304 | correlated | original_periodic | 8.265 | 4.368 | 52.30 |
| 1000000 | 71 | 32768 | correlated | full | 5.129 | 1.685 | 11.19 |
| 1000000 | 71 | 32768 | correlated | original_static | 3.977 | 0.000 | 0.00 |
| 1000000 | 71 | 32768 | correlated | ordinary | 3.675 | 0.000 | 0.00 |
| 1000000 | 71 | 32768 | correlated | original_periodic | 25.267 | 21.388 | 16.62 |
| 1000000 | 71 | 98304 | correlated | lookup_only | 22.530 | 19.792 | 53.77 |
| 1000000 | 71 | 98304 | correlated | original_periodic | 25.841 | 21.592 | 54.51 |
| 1000000 | 71 | 98304 | correlated | cache_only | 5.464 | 1.279 | 41.02 |
| 1000000 | 71 | 98304 | correlated | original_static | 4.651 | 0.000 | 0.00 |
| 1000000 | 71 | 98304 | correlated | full | 4.174 | 1.170 | 32.23 |
| 1000000 | 71 | 98304 | correlated | cache_lookup | 4.166 | 1.261 | 41.02 |
| 1000000 | 71 | 98304 | correlated | ordinary | 3.766 | 0.000 | 0.00 |
| 1000000 | 71 | 98304 | correlated | prepared | 23.951 | 19.714 | 53.99 |
| 1000000 | 103 | 32768 | correlated | original_static | 4.058 | 0.000 | 0.00 |
| 1000000 | 103 | 32768 | correlated | ordinary | 3.746 | 0.000 | 0.00 |
| 1000000 | 103 | 32768 | correlated | full | 5.200 | 1.667 | 7.39 |
| 1000000 | 103 | 32768 | correlated | original_periodic | 25.517 | 21.544 | 16.68 |
| 1000000 | 103 | 98304 | correlated | original_static | 4.627 | 0.000 | 0.00 |
| 1000000 | 103 | 98304 | correlated | ordinary | 3.717 | 0.000 | 0.00 |
| 1000000 | 103 | 98304 | correlated | full | 4.151 | 1.158 | 26.04 |
| 1000000 | 103 | 98304 | correlated | original_periodic | 25.749 | 21.524 | 51.83 |
| 1000000 | 71 | 98304 | independent | full | 3.866 | 0.085 | 0.00 |
| 1000000 | 71 | 98304 | independent | original_static | 3.778 | 0.000 | 0.00 |
| 1000000 | 71 | 98304 | independent | ordinary | 3.769 | 0.000 | 0.00 |
| 1000000 | 71 | 98304 | independent | original_periodic | 4.848 | 1.072 | 0.00 |
