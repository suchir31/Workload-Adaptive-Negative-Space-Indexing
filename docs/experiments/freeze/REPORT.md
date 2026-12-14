# Pre-freeze evaluation: selection scalability and end-to-end integration

**Verdict: ready to freeze.** No change to the library was needed:
- greedy selection is not a bottleneck on the final path;
- the execution optimizations are active in the online adaptive session and shorten the
  workload-shift run 6.7× at equal pruning, recovery and correctness.

One limitation of the older `OptimizedCertSkip` packing step is documented below. It is
not on the final path.

**Setup.**
- Machine: Apple M-series (arm64), macOS 26.5, Python 3.9.6, pyarrow 19.0.1, DuckDB 1.4.5,
  optimized native build, warm page cache.
- Inputs: the hash-checked optimization-study datasets and the existing 500 MB synthetic
  file; nothing was regenerated.
- Raw outputs: [measured/](measured/).

## 1. Greedy selection scalability

Pools come from N distinct off-diagonal queries on the 1M-row correlated file (100 row
groups). Times are medians of 3 runs
([selection_scalability.csv](measured/selection_scalability.csv)).

| Distinct queries | Certificates | Cold verification | Warm (cached) preparation | Native greedy | `Phase3CertSkip` selection + packing |
|---:|---:|---:|---:|---:|---:|
| 40 | 3,200 | 227 ms | 28 ms | 0.24 ms | 0.6 ms |
| 160 | 12,800 | 897 ms | 138 ms | 1.1 ms | 2.1–3.3 ms |
| 640 | 51,200 | 4.0 s | 0.99 s | 5.3 ms | 9.6–17 ms |
| 2,560 | 204,801 | 22.8 s | 11.1 s | 38 ms | 62–161 ms |

The `Phase3CertSkip` column gives the range over budgets of 32 KB, 96 KB and 1 MB. The
native greedy column is at a 96 KB budget; it hardly depends on the budget.

- **Native greedy scales near-linearly:** 64× the certificates takes 160× the time. It
  is already a lazy greedy: cached marginal gains are upper bounds, and only the best
  entry is re-evaluated (`cpp/selector.cpp`). Nothing more is to be gained from lazy
  greedy.
- **Greedy is a small share of build and refresh time:**
  - ≤0.4% of cold verification at every pool size, and ≤1% for the complete
    `Phase3CertSkip` packing;
  - in the representative adaptive workload, selection over 19 refreshes took 0.074 s of
    a 2.64 s run ([historical rerun](../optimization/rerun/summary-exact-fill-grid.csv));
  - verification (cold) and the cached preparation scan dominate.
- **Limitation, not on the final path.** `OptimizedCertSkip.pack()` follows the native
  greedy with an *exact-fill* loop in Python. That loop copies the index and re-measures
  its full resident size for each remaining proof, so its cost grows superlinearly once
  the budget binds:

  | Distinct queries | Budget | `OptimizedCertSkip.pack()` per build |
  |---:|---:|---:|
  | 40 | 32 KB | 1.0 s |
  | 160 | 96 KB | 9.5 s |

  The historical workloads (12 query templates per window) never reach this. Fixing it
  would mean changing how exact memory accounting is done during packing, which this
  freeze rules out. `Phase3CertSkip`, the integrated session, packs per region in native
  code and does not have the problem. Use `Phase3CertSkip` for workloads with many
  distinct queries.

## 2. End-to-end integration

**Workload.** This repeats the historical adaptive-rerun protocol: 240 training queries,
then a 400-query stream that shifts at query 200, epoch 20, window 40. Variants are
interleaved per query in a seeded shuffled order. Three repetitions were run on the
1M-row files and one on 500 MB. Every one of the 16,000 results matched DuckDB, and
charged memory was asserted within budget after every query
([integration_summary.csv](measured/integration_summary.csv)).

**Are the optimizations used online? Yes.** The harness records the arguments the
session actually passed to `execute_fast`:
- `late_materialize`, `sparse_decode` and `batched` were all `True`;
- a `BypassPolicy` was set;
- the same DuckDB connection was used for all 400 queries;
- with the switches off, every query reports `original_native`.

On 500 MB, the 22 queries right after the shift, before the refresh, had no certificate
coverage. The bypass sent them to DuckDB (`no_certificate_coverage`), and the remaining
378 queries stayed native (`pruning_pays`). On the 1M-row files the bypass correctly
stays native (`below_bypass_size`).

### Primary case: 1M correlated rows, 96 KB budget

| | Previous (`OptimizedCertSkip`, fresh connection) | Previous, reused connection | **Integrated (`Phase3CertSkip`)** | Integrated, optimizations off |
|---|---:|---:|---:|---:|
| Total, 400 queries including refresh | 2.795 s | 1.477 s | **0.417 s** | 0.668 s |
| Query time | 2.493 s | 1.172 s | **0.352 s** | 0.603 s |
| Refresh time (number of refreshes) | 0.302 s (19) | 0.305 s (19) | **0.065 s (2)** | 0.065 s (2) |
| Query p50 | 5.73 ms | 2.55 ms | **0.77 ms** | 1.30 ms |
| Pruning before / after the shift | 80.0% / 70.8% | 80.0% / 70.8% | 80.0% / 70.8% | 80.0% / 70.8% |
| Recovery after the shift | 60 queries | 60 queries | 60 queries | 60 queries |
| Peak charged memory (budget 98,304 B) | 22,781 B | 22,781 B | 51,414 B | 51,414 B |

### Other cases: total time for 400 queries

| Case | Previous, fresh | Previous, reused | **Integrated** | Integrated, off | Pruning after shift / recovery |
|---|---:|---:|---:|---:|---|
| 1M correlated, 32 KB | 2.783 s | 1.490 s | **0.621 s** | 0.900 s | 70.8% / 60 for all |
| 1M independent, 96 KB | 4.049 s | 2.720 s | **0.829 s** | 1.951 s | 0% for all (no certificates exist) |
| synth 500 MB, 96 KB | 33.22 s | 31.85 s | **5.22 s** | 9.58 s | 72.6% / 60 for all |

### Findings

- **End-to-end speedup:**
  - Against the previous adaptive session, the integrated one is 6.7× faster on the
    primary case and 6.4× faster on 500 MB.
  - Against the previous session with connection reuse, it is 3.5× faster.
  - With the same session and same index, the execution optimizations alone account for
    1.60× (primary), 2.35× (independent) and 1.83× (500 MB). All of these are well above
    the 15% bar, so no further optimization is warranted.
- **Pruning and recovery are identical** in every case and variant: the same post-shift
  pruning and the same 60-query recovery. Both sessions stay within budget throughout.
- **Charged memory is measured differently in the two sessions.** `Phase3CertSkip`
  charges its reader-footer pool and proof cache, plus the index, against the same
  budget, so its peak is higher but still within it. Neither figure is process RSS, and
  the DuckDB connection is outside both.
- **Refresh decisions.** Of the 19 epoch boundaries, `Phase3CertSkip` (triggers on by
  default) refreshes only 2–6 times; its drift triggers skip the rest. Refresh overhead
  therefore falls from about 0.30 s to 0.07 s, with recovery unchanged.

## Handover for Madhurya

1. **Use `Phase3CertSkip`** for the final evaluation. It is the integrated session, and
   all its optimizations are on by default. `OptimizedCertSkip` and `CertSkip` remain
   unchanged to reproduce historical results.
2. **Build:** `.venv/bin/pip install -e .` (Release). Then check: `.venv/bin/python -m pytest -q`
   (106 tests should pass).
3. **Execution comparison** (every variant and DuckDB, 10 MB–1 GB, NYC Taxi, independent
   data). Data-generation steps are in the
   [performance report](../performance/REPORT.md#benchmark-commands-for-madhurya).

   ```bash
   .venv/bin/python -m examples.performance_benchmark --output results/performance-<date>
   ```
4. **Adaptive workload-shift comparison** (about 3 minutes; this report):

   ```bash
   .venv/bin/python -m examples.integration_shift --output results/integration-shift-<date> \
       [--repeats 3] [--large data/phase3-scale-final/synth_1GB.parquet --large-repeats 1]
   ```
5. **Selection scalability** (about 3 minutes):

   ```bash
   .venv/bin/python -m examples.selection_scalability --output results/selection-scalability-<date> \
       [--sizes 40 160 640 2560] [--budgets 32768 98304 1048576]
   ```

   `--pack-limit` (default 160) caps the pool size at which the slow
   `OptimizedCertSkip.pack` is timed.

All three scripts stop with an error on any wrong result or budget violation. They also
write a `manifest.json` with versions and input hashes.

**Caveats to state when reporting:**
- Timings are warm-cache, single-machine measurements. A cold-cache run now exists (Apple M5, local SSD, `sudo purge` per block; see [cold-cache report](../cold-cache/REPORT.md)); remote/object storage is still not evaluated.
- The bypass constants (22 and 30 GB/s, 256 MiB, 5 ms) were measured here; tune them with
  `BypassPolicy(...)` on other hardware.
- The 500 MB integration case is a single repetition.
