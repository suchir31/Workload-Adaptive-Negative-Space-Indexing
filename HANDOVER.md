# CertSkip final handover (certskip-final-v1.0)

For Madhurya's final evaluation. The implementation is frozen; the optimization phase is
complete.

## Recommended implementation

**`Phase3CertSkip`** (`from certskip import Phase3CertSkip`) is the final integrated
session. Its defaults are the evaluated configuration:
- greedy certificate selection under a memory budget;
- the proof cache and adaptive refresh;
- native execution with sparse decoding and batched reads;
- a cost-aware DuckDB bypass on one session-owned connection.

```python
from certskip import Phase3CertSkip, Interval as I, Region as R, Workload

with Phase3CertSkip(["data.parquet"], memory_budget=98304, epoch_size=20,
                    window_size=40, candidate_strategy="queries") as s:
    s.train(training_workload)            # a Workload of observed queries
    r = s.execute(R.of(x=I(10, 14), y=I(60, 70)))
    r.table, r.stats.row_groups_skipped, r.stats.execution_path, r.stats.path_reason
```

`CertSkip`, `OptimizedCertSkip` and the CLI are kept unchanged so historical results can
be reproduced; they are not the recommended path. In particular,
`OptimizedCertSkip.pack()` is slow when the budget binds on many distinct queries. See
[the freeze report](docs/experiments/freeze/REPORT.md#1-greedy-selection-scalability).

## 1. Install and verify

You need Python 3.9–3.13, a C++20 compiler, and macOS 12+ or Linux. Dependencies are
declared in `pyproject.toml`:
- runtime: `duckdb>=1.1,<2` and `pyarrow==19.0.1`;
- `test`: pytest and numpy;
- `plot`: matplotlib.

```bash
python3 -m venv .venv
.venv/bin/python -m pip install --upgrade pip
.venv/bin/python -m pip install -e '.[test,plot]'     # builds the native module (Release)
.venv/bin/python -m pytest -q                         # expect: 106 passed
.venv/bin/python -m examples.demo                     # expect: PASS
```

Optional native tests:

```bash
.venv/bin/python -m pip install cmake pybind11
.venv/bin/cmake -S . -B build/cmake -DPython_EXECUTABLE="$PWD/.venv/bin/python"
.venv/bin/cmake --build build/cmake --parallel 8
.venv/bin/ctest --test-dir build/cmake
```

CMake defaults to Release. Never benchmark a Debug or unoptimized build: the CMake build
writes the module into `certskip/` in place.

## 2. Datasets

`data/` and `results/` are git-ignored. Every input below is regenerated deterministically
and byte-identically: the benchmarks check hashes and refuse inputs that have changed.

```bash
.venv/bin/python - <<'PY'
from pathlib import Path
from examples.phase3_scalability import generate_scale_parquet
from examples.optimization_study import data_file
d = Path('data/phase3-scale-final'); d.mkdir(parents=True, exist_ok=True)
for name, rows, group in [('10MB', 125_000, 12_500), ('100MB', 1_250_000, 50_000),
                          ('500MB', 6_250_000, 125_000), ('1GB', 12_500_000, 100_000)]:
    generate_scale_parquet(d / f'synth_{name}.parquet', rows, group, 71)
o = Path('results/optimization-study'); o.mkdir(parents=True, exist_ok=True)
for mode in ('correlated', 'independent'):
    data_file(o, 1_000_000, 71, mode)          # hash-checked by integration/selection scripts
PY
```

NYC Taxi (public NYC TLC data, January 2024 yellow trips, rewritten into 60 row groups of
50,000 rows):

```bash
mkdir -p data/real
curl -L -o data/real/yellow_tripdata_2024-01.parquet \
  https://d37ci6vzurychx.cloudfront.net/trip-data/yellow_tripdata_2024-01.parquet
# expected sha256 c4d59da7bbc8abaeeeb1727947ee93d9891a71acb42854bd80db1571b2030510
.venv/bin/python -c "import pyarrow.parquet as pq; pq.write_table(pq.read_table('data/real/yellow_tripdata_2024-01.parquet'), 'data/real/nyc_taxi_60rg.parquet', row_group_size=50000)"
# expected sha256 24c7bfb8e95590afdd085425f9f17bb1c9c7e0467f67c19b7d535f80f8299758
```

## 3. Benchmarks

Write each run to a new `results/` directory. Every script:
- checks every result against DuckDB and stops on any mismatch or budget violation;
- writes a `manifest.json` with versions and input hashes.

| Purpose | Command | Time |
|---|---|---|
| Execution: every optimization ablation and DuckDB, synthetic 10 MB–1 GB, NYC, independent | `.venv/bin/python -m examples.performance_benchmark --output results/performance-<date>` | ~2 min |
| Adaptive workload shift: previous vs integrated session (correctness, budget, pruning, recovery, end-to-end time) | `.venv/bin/python -m examples.integration_shift --output results/integration-shift-<date>` | ~3 min |
| Greedy selection scalability vs build cost | `.venv/bin/python -m examples.selection_scalability --output results/selection-scalability-<date>` | ~3 min |
| Core correctness of the adaptive session over all nine historical cases | `.venv/bin/python -m examples.final_validation --output results/final-validation.json` | ~1.5 min |

Useful options:
- `performance_benchmark`: `--sizes 10MB 100MB 500MB 1GB`, `--repeats N` (at least 5),
  `--budget`, `--data-dir`, `--nyc`, `--independent`.
- `integration_shift`: `--repeats 3`, `--large <parquet>`, `--large-repeats 1`.
- `selection_scalability`: `--sizes 40 160 640 2560`, `--budgets 32768 98304 1048576`,
  `--pack-limit 160`.

## 4. Results and where they are

| Topic | Report | Measured data |
|---|---|---|
| Pre-freeze evaluation (latest; freeze verdict) | [docs/experiments/freeze/REPORT.md](docs/experiments/freeze/REPORT.md) | `docs/experiments/freeze/measured/` |
| Execution optimizations before vs after | [docs/experiments/performance/REPORT.md](docs/experiments/performance/REPORT.md), [CHANGES.md](docs/experiments/performance/CHANGES.md) | `docs/experiments/performance/measured/` |
| Core: selection, memory, adaptive indexing | [docs/experiments/final/REPORT.md](docs/experiments/final/REPORT.md) | `docs/experiments/optimization/` |

Historical artifacts under `docs/experiments/` are preserved unchanged, and baseline
hashes are listed in `docs/experiments/baseline-sha256.json`.

Headline results, each against controls measured in the same run:
- **1 GB with certificate coverage:** 23.0 ms p50, against 48.9 ms before and 36.3 ms for
  DuckDB.
- **Adaptive workload shift, 400 queries:** 0.42 s, against 2.80 s for the previous
  session, with identical pruning (70.8%), recovery (60 queries) and correctness.

## 5. Caveats to carry into the final report

- Timings are single-machine (Apple M-series) and warm-cache, not cold-storage. A cold-cache run now exists (Apple M5, local SSD, `sudo purge` per block; see [cold-cache report](docs/experiments/cold-cache/REPORT.md)); remote/object storage is still not evaluated.
- Charged memory is the budgeted CertSkip state, not process RSS. DuckDB connections and
  transient Arrow buffers are outside it.
- The bypass constants (22 and 30 GB/s, 256 MiB minimum, 5 ms fresh-connection cost) were
  measured on this machine. On other hardware, tune them with
  `BypassPolicy(...)`/`Phase3CertSkip(bypass=...)`.
- Below 256 MiB with no pruning possible, the native path can trail DuckDB slightly
  (NYC: 8.2 ms against 6.6 ms).
