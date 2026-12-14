# Soundness fuzzing and mechanism ablation

Run `results/soundness-fuzz-20261213` (copied to [measured/](measured/)). Commit
2fe003b, Apple M5, 10 cores, Python 3.9.6, pyarrow 19.0.1, DuckDB 1.4.5, numpy 2.0.2.

```bash
.venv/bin/python -m examples.soundness_fuzz --output results/soundness-fuzz-20261213 \
    --files 5000 --queries-per-file 200 --streams 50     # 33 s on 10 workers
```

Without `--files`/`--queries-per-file` the script runs a quick 10,000-case check
(50 files × 200 queries, same seed). `tests/test_soundness_fuzz.py` runs 6,000 cases.

## What is tested

The system under test is the unmodified final pipeline:
- `Phase3CertSkip.train`: native exact verification, greedy selection and the compiled
  bitmap index. Strategy is `queries` or `refined`, chosen per file.
- The native planner, `Reader.plan_indexed`: statistics pruning followed by certificate
  lookup.

**Inputs.**
- 5,000 random Parquet files, each with 2–6 row groups of 1–40 rows.
- Columns:
  - `int64`, `int32` and `uint8`, with type extremes and a small domain of −3..3, so
    endpoints often coincide;
  - `string`;
  - a `float64` payload containing −0.0, NaN, ±inf and NULLs.
- NULL rate per file is 0, 5, 20 or 50%. Some column chunks are constant or entirely
  NULL.
- 3–14 random training rectangles per file.

**Queries.**
- 200 per file: 45% shrunk from a training rectangle, 15% shrunk from a selected
  certificate, and 40% fully random.
- Shrinking often keeps endpoints equal and flips their open/closed flags.
- In 25% of files (1,265), the Parquet file is atomically replaced after the index is
  built and before the queries run.

**Check.** A case is one (file, query) pair. Every skipped row group is compared with a
brute-force scan using SQL semantics, in which NULL never satisfies a comparison.

**Float predicates** are outside the predicate language. All 25,000 attempts, using
float bounds and integer bounds on a float column, were rejected.

## Result with every mechanism enabled

| Cases | Row groups skipped | of which by certificates | Wrong skips | Reference-model disagreements |
|---:|---:|---:|---:|---:|
| 1,000,000 | 1,745,516 | 280,864 | **0** | 0 |

## Mechanism ablation

Each switch disables one mechanism in a Python reference model of the skip decision.
With every switch on, the model reproduced the native skip set exactly on all
1,000,000 cases. The native core was not changed.

The table splits the 1,000,000 cases into 50 independent streams of 20,000. "First
counterexample" is the number of cases until the first wrong skip in a stream.

| Mechanism disabled | First counterexample (whole run) | Median over 50 streams | Worst stream | Streams that found one | Cases with a wrong skip |
|---|---:|---:|---:|---:|---:|
| Full containment (use certificate on partial overlap) | 3 | 3 | 404 | 50/50 | 296,224 (29.6%) |
| File-version check (stale certificate reused after replacement) | 424 | 810 | 3,811 | 50/50 | 17,239 (1.7%) |
| NULL scope (drop rows with any NULL before verifying) | 202 | 10 | 613 | 50/50 | 115,224 (11.5%) |
| Closed boundaries in containment (ignore open/closed) | 3 | 168.5 | 1,605 | 50/50 | 26,401 (2.6%) |
| Closed boundaries in min/max pruning (equal endpoint excludes) | 1 | 8 | 67 | 50/50 | 97,388 (9.7%) |
| *None (full system)* | — | — | — | 0/50 | **0** |

Notes:
- **The version mutant** can fail only in files replaced after build (25% of files).
  This explains its larger N.
- **How the NULL mutant was chosen.** Any per-term treatment of NULL in the verifier is
  sound: treating NULL as a value, or as matching, can only add matches, and therefore
  only removes certificates. The unsound NULL failure is an over-broad NULL filter,
  where a NULL in an unrelated column hides a row that matches. That is the mutant
  tested here.
- These are seeded random tests, not a proof. Hypothesis is not installed, and the
  random generator is used for speed and exact reproducibility.
