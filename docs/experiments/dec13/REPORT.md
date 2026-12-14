# December 13, 2026 experiments

This report covers six experiments run on Dec 13, 2026. Each one has its own report, with
the full tables, in a sibling folder. Every number below is copied from the CSV/JSON
files in that experiment's `measured/` folder.

All runs: Apple M5 (arm64), macOS 26.5, Python 3.9.6, PyArrow 19.0.1, DuckDB 1.4.5. The
exception is the x86 decomposition in engine isolation, which reuses an earlier WSL2 x86_64
run. Every manifest records the commit, the exact command and SHA-256 hashes of external
inputs. The fuzzing and fault tests generate their data from recorded seeds.

**Provenance.** The runs were made from commits on a local working branch,
`research-extensions-20261213`, which was not published. This branch rebuilds that work as
clean commits. The experiment scripts are byte-identical to the versions that ran, with two
exceptions: `examples/manifest_util.py` now writes repo-relative paths, and
`examples/soundness_fuzz.py` now defaults to 10,000 cases. Absolute local paths in the
committed manifests were replaced by repo-relative ones. No measured value was changed.

| Experiment | Rerun | Report |
|---|---|---|
| Soundness fuzzing + ablation | `python -m examples.soundness_fuzz --output results/soundness-fuzz-<date> --files 5000 --queries-per-file 200 --streams 50` (1M cases; omit `--files`/`--queries-per-file` for a 10,000-case check) | [soundness-fuzz](../soundness-fuzz/REPORT.md) |
| Correlated TPC-H SF1 | `python -m examples.tpch_benchmark --output results/tpch-sf1-<date> --sf 1 --repeats 5` | [tpch](../tpch/REPORT.md) |
| Modified greedy selector | `python -m examples.modified_greedy_study --output results/modified-greedy-<date>` | [modified-greedy](../modified-greedy/REPORT.md) |
| Cold cache | `python -m examples.cold_cache --output results/cold-cache-<date> --purge` (needs `sudo`) | [cold-cache](../cold-cache/REPORT.md) |
| Engine isolation | `python -m examples.engine_isolation --output results/engine-isolation-<date>` | [engine-isolation](../engine-isolation/REPORT.md) |
| Fault / invalidation tests | `python -m examples.fault_tests --output results/fault-tests-<date> --trials 20` | [fault-tests](../fault-tests/REPORT.md) |

## Soundness fuzzing

- **Scale:** 1,000,000 random (file, query) cases from seed 20261213.
- **Skips:** 1,745,516 row groups skipped, 280,864 of them by certificates.
- **0 wrong skips.** A wrong skip means skipping a row group that contains a matching row.
- **Reference model:** a Python model of the skip decision produced exactly the native skip
  set on every case (0 disagreements).

**Ablation.** Each test-only switch disables one safety mechanism, and lives only in the
Python reference model. Each switch was run on 50 streams of 20,000 cases, and every stream
found a wrong skip (50/50 for all five).

| Mechanism disabled | Median cases to first wrong skip | Wrong-skip rate per case |
|---|---:|---:|
| Containment (certificate used on mere intersection) | 3 | 29.6% |
| Version check | 810 | 1.7% |
| NULL scope | 10 | 11.5% |
| Closed bounds, containment | 168.5 | 2.6% |
| Closed bounds, min/max | 8 | 9.7% |

## Correlated TPC-H SF1

- **Data:** `lineitem`, 6,001,215 rows (6.0M) in 121 row groups.
- **Workload:** 76 jointly empty and 24 matching evaluation queries.

**Shipdate-sorted layout.** Min/max already skips every row group for all 76 empty queries,
so certificates add nothing.

**Natural (generator) order.**

| Query type | Certificates on | Certificates off | DuckDB |
|---|---:|---:|---:|
| Jointly empty, p50 | 0.05 ms | 10.5–11.0 ms | 8.3–8.4 ms |
| Matching, p50 | 283.45 ms | 282.84 ms | **240.05 ms** |

- **Matching queries:** DuckDB is faster.
- **Index:** 31,728 bytes (31.7 KB), built in 0.62 s.
- **Whole 76/24 mix:** certificates break even against certificates-off at query 82
  (624 ms build ÷ 7.67 ms saved per query = 81.4).
- **Against DuckDB:** never breaks even. Mean per query is 69.5 ms for CertSkip against
  68.3 ms for DuckDB.

## Modified greedy selector

**The selector.** It returns the better of the greedy selection and the best single
candidate. It is opt-in: `certskip.selection.select_modified`.

**The guarantee.** It covers at least (1−1/e)/2 of the optimum, with respect to the additive
cost estimates (Khuller, Moss & Naor, *IPL* 70(1):39–45, 1999). Compiled index bytes are
checked separately, outside this bound.

**Results.** It matched plain greedy on all 24 exact instances and all 72 held-out
configurations. It never picked the single candidate.

| Policy | Exact instances, mean / min fraction of optimum | Held-out (72), mean / min fraction of lower-bound optimum |
|---|---|---|
| Modified greedy | 0.9961 / 0.9419 | 0.923 / 0.679 |
| Plain greedy | 0.9961 / 0.9419 | 0.923 / 0.679 |

The held-out "optimum" is a lower bound, because scipy was unavailable.

## Cold cache

- **Setup:** ARM (Apple M5), local SSD, 96 KiB index, 5 repetitions.
- **Purge:** `sudo purge` runs before every 8-query block.

| | NYC (high overlap) | 1 GB synthetic |
|---|---:|---:|
| 8-query block, certificates on | 69 ms | 238 ms |
| 8-query block, DuckDB | 146 ms | 413 ms |
| First (cold) query, certificates on | 28.2 ms | 58.6 ms |
| First (cold) query, DuckDB | 63.5 ms | 111.9 ms |
| Physical reads saved vs certificates off | 8.6% | 4.2% |

**Physical reads.** Physical disk reads fell much less than the planner's skipped bytes
(86% / 80%). The gain comes mostly from decoding fewer column chunks, not from reading
proportionally fewer bytes.

## Engine isolation

**x86 decomposition.** This reuses the earlier WSL2 x86_64 run, whose inputs are in
[engine-isolation/x86-inputs](../engine-isolation/x86-inputs/).

| | 500 MB | 1 GB |
|---|---:|---:|
| Full-file scan slowdown vs DuckDB | 2.1× | 2.8× |
| Executor gap to DuckDB | 60 ms | 165 ms |
| Recovered by pruning | 53 ms | 127 ms |

- **x86 losses:** they come from decode and executor cost, not from pruning.
- **PyArrow→DuckDB route (arm64):** decoding whole row groups with PyArrow and then running
  DuckDB is 2.7–4.8× slower than DuckDB alone. Pruning 80–86% of row groups only about
  cancels that penalty.

## Fault and invalidation tests

**Result:** across 6 scenarios, 0 wrong results and 0 stale certificates applied.

**File changed, still valid** (rows appended in place, rewrite with the same name, row group
removed):
- The version token changed, so queries ran without certificates.
- Re-verification took 4.7–9.4 ms.

**File made invalid** (raw bytes appended after the footer, schema change):
- Every query and refresh raised an error (fail closed).

**Replace during adaptive refresh** (20 trials):
- 18 trials: the refresh aborted with `FileChangedError`.
- 2 trials: the refresh built an index keyed to the old file, which was never applied.

## Limitations

- No float, DATE or DECIMAL predicates. TPC-H dates are stored as integer days and decimals
  as doubles.
- TPC-H SF10 was not run.
- The 72-configuration optimum in the selector study is a lower bound (scipy unavailable).
- The cold-cache run used a local SSD, not remote storage. Remote or object storage has not
  been evaluated.
- Single machine for all new runs. The x86 numbers come from an earlier run, not a new one.
