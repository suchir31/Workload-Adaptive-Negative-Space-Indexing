# Execution optimizations: before versus after

Run: `results/performance-20261204` (copied to [measured/](measured/)). Apple M-series (arm64),
macOS 26.5, Python 3.9.6, pyarrow 19.0.1, DuckDB 1.4.5, optimized (`Release`) native build,
warm OS page cache.

**Method.** Every variant ran in the same process, interleaved in shuffled order.
Each variant ran 8 queries × 5 repeats = 40 samples per cell. All 4,640 results matched
DuckDB exactly (`all_correct: true`). *Before* is `phase3_original`, the previous native
path, measured in this run. Every speedup below is against controls from this same run.

**Scenarios.**
- **coverage**: a certificate index trained on the workload, with a 98,304-byte budget.
- **no_coverage**: an empty index, so certificates cannot prune anything (the worst case).

**Changes.** What changed is in [CHANGES.md](CHANGES.md).

## Headline: p50 latency (ms)

| Dataset | Scenario | Before | After (`combined`) | DuckDB session | After vs before | After vs DuckDB |
|---|---|---:|---:|---:|---:|---:|
| synth 10 MB | coverage | 0.210 | **0.187** | 1.193 | 1.12× | 6.38× faster |
| synth 100 MB | coverage | 3.733 | **2.165** | 5.562 | 1.72× | 2.57× faster |
| synth 500 MB | coverage | 21.712 | **10.938** | 20.170 | 1.99× | 1.84× faster |
| synth 1 GB | coverage | 48.889 | **22.996** | 36.303 | 2.13× | 1.58× faster |
| NYC Taxi | coverage | 3.946 | **2.827** | 6.600 | 1.40× | 2.33× faster |
| independent 1M | coverage¹ | 4.853 | **1.978** | 3.411 | 2.45× | 1.72× faster |
| synth 10 MB | no coverage | 0.817 | **0.535** | 0.986 | 1.53× | 1.84× faster |
| synth 100 MB | no coverage | 8.252 | **3.906** | 5.515 | 2.11× | 1.41× faster |
| synth 500 MB | no coverage | 49.530 | **22.081** (bypass) | 20.228 | 2.24× | 0.92× (+1.9 ms) |
| synth 1 GB | no coverage | 101.405 | **40.896** (bypass) | 37.544 | 2.48× | 0.92× (+3.4 ms) |
| NYC Taxi | no coverage | 13.480 | **8.229** | 6.574 | 1.64× | 0.80× (+1.7 ms) |
| independent 1M | no coverage | 4.690 | **1.945** | 3.147 | 2.41× | 1.62× faster |

¹ Correlation certificates cannot prune independent data (0% pruning). The gain there
comes entirely from execution.

p95 at 1 GB with coverage fell from 58.64 ms to 24.85 ms, and at 500 MB from 25.29 ms
to 12.07 ms.

**Against the stated targets.** The task quoted 500 MB at 24.082 ms against DuckDB's
23.198 ms, and 1 GB at 60.352 ms against 38.677 ms. Those figures came from an earlier
session and build, so they are not compared directly. In this run, with the same
coverage scenario, CertSkip is now below DuckDB at both sizes:
- 500 MB: 10.94 ms against 20.17 ms;
- 1 GB: 23.00 ms against 36.30 ms.

The wins at 10 MB, 100 MB and NYC are kept and widened.

## Which optimization did what (p50 ms, coverage)

| Variant | 100 MB | 500 MB | 1 GB | NYC |
|---|---:|---:|---:|---:|
| `phase3_original` (before) | 3.733 | 21.712 | 48.889 | 3.946 |
| late materialization, one read per group | 3.842 | 20.446 | 41.450 | 4.046 |
| late materialization, batched read | 3.274 | 17.495 | 40.358 | 3.143 |
| + sparse decoding (`sparse_batched`) | **2.093** | **10.879** | **23.125** | **2.901** |
| bypass only (native chosen) | 3.706 | 21.538 | 47.693 | 3.906 |
| combined (all on) | 2.165 | 10.938 | 22.996 | 2.827 |

- **Sparse decoding is the main win.** It halves time at 500 MB and 1 GB. The old path
  decoded every non-predicate column of every surviving group to keep a few rows.
- **Batched versus individual reads.** Batching was 1.03–1.17× faster with coverage.
  Without coverage it was mixed: at 1 GB, per-group reads took 59.8 ms and batched reads
  64.3 ms, with a noisy p95. Batching stays the default because it is never meaningfully
  worse with pruning. It is a small effect next to sparse decoding.
- **Bypass** chose the native path for every coverage query, with reason `pruning_pays`
  or `below_bypass_size`, so it adds nothing there. The decision itself costs
  0.6–2.4 µs and planning 1–3 µs per query.

## Bypass when no pruning is possible

The policy sent every no-coverage query at 500 MB and 1 GB to DuckDB (reason
`no_certificate_coverage`):
- 500 MB: 49.5 ms → 22.1 ms;
- 1 GB: 101.4 ms → 40.9 ms.

Without the bypass, the best native path (`sparse_batched`) would take 22.95 ms at
500 MB and 47.28 ms at 1 GB. The remaining 1.9–3.4 ms over a direct DuckDB session
query comes from planning, the temporary view on the shared connection, and the
snapshot re-check.

Below 256 MiB the policy stays native by design.

| Dataset (no coverage) | Native | DuckDB | Outcome |
|---|---:|---:|---|
| 10 MB | 0.53 ms | 0.99 ms | native is faster |
| 100 MB | 3.91 ms | 5.52 ms | native is faster |
| NYC | 8.23 ms | 6.57 ms | native is 1.7 ms slower; DuckDB's better vectorized scan wins |

NYC is the one remaining no-pruning gap. To route small files as well, set
`BypassPolicy(min_bypass_bytes=...)` lower. The policy's constants are estimates for
this machine.

## Connection reuse (adapter path)

| Dataset | Fresh connection | Reused connection |
|---|---:|---:|
| 10 MB | 5.78 ms | 2.67 ms |
| 100 MB | 18.25 ms | 14.79 ms |
| NYC | 20.88 ms | 17.00 ms |

These figures are for the coverage scenario. A fresh DuckDB connection costs 4–9 ms by
itself: compare `duckdb_fresh` with `duckdb_session`. The bypass therefore uses the
session's connection. The adapter variants are skipped above 600 MB.

## Memory and pruning

- The optimizations do not change index contents, selection or the budget:
  - `index_bytes` is identical across native variants, for example 9,104 bytes at 1 GB;
  - pruning is unchanged: 80% on the synthetic data, 86.0% on NYC;
  - the per-variant test asserts identical skip counters against the baseline.
- `reader_pool_bytes` (charged footer cache) ranges from 13–92 KB.
- The process peak RSS was 2.04 GB over the whole benchmark. That is the entire process,
  including 1 GB result reads, not charged CertSkip memory.
- The DuckDB connection is outside the certificate budget.

## Verification

- Every benchmark result was compared with DuckDB: 4,640 queries, all correct.
- `pytest`: 106 passed, of which 17 are new regression tests in `tests/test_performance.py`:
  - all eight switch combinations against the baseline and DuckDB, on mixed and nullable
    types;
  - row order;
  - an empty, predicate-only or invalid group list;
  - policy decisions;
  - forced bypass preserving the caller's connection;
  - a file change during bypass raising `FileChangedError`;
  - the session connection lifecycle and causal window.
- `ctest`: passed.

## Benchmark commands for Madhurya

```bash
# 1. Optimized native build (pip builds Release; CMake now defaults to Release too)
.venv/bin/pip install -e .
# or: .venv/bin/cmake -S . -B build/cmake && .venv/bin/cmake --build build/cmake --parallel 8

# 2. Inputs (any that are missing are skipped)
.venv/bin/python - <<'PY'
from pathlib import Path
from examples.phase3_scalability import generate_scale_parquet
from examples.optimization_study import data_file
d = Path('data/phase3-scale-final'); d.mkdir(parents=True, exist_ok=True)
for name, rows, group in [('10MB', 125_000, 12_500), ('100MB', 1_250_000, 50_000),
                          ('500MB', 6_250_000, 125_000), ('1GB', 12_500_000, 100_000)]:
    generate_scale_parquet(d / f'synth_{name}.parquet', rows, group, 71)
o = Path('results/optimization-study'); o.mkdir(parents=True, exist_ok=True)
data_file(o, 1_000_000, 71, 'independent')
PY
# NYC Taxi: data/real/nyc_taxi_60rg.parquet (existing file)

# 3. Full comparison (this report: ~2 minutes)
.venv/bin/python -m examples.performance_benchmark --output results/performance-<date>

# Options: --sizes 10MB 100MB 500MB 1GB  --repeats 5 (minimum 5)  --budget 98304
#          --data-dir / --nyc / --independent to point at other inputs
```

Outputs:
- `queries.csv`: every sample, with its path and reason;
- `summary.csv`: p50/p95/mean, planning/execution, decision cost, pruning, memory and
  speedups;
- `builds.csv`;
- `manifest.json`: environment, input hashes and policy constants.

The run stops with an error if any result differs from DuckDB.

In code, every switch is independent. For example,
`Phase3CertSkip(files, ..., late_materialize=False, sparse_decode=False, batched=False, bypass=False)`
reproduces the previous behaviour. `execute_fast(..., bypass=BypassPolicy(...), connection=conn)`
sets the bypass policy and supplies a reusable DuckDB connection.
