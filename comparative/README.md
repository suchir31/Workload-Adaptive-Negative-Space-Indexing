# Comparative evaluation: CertSkip against competing data-skipping baselines

An isolated extension: no CertSkip source, frozen results, reports or earlier benchmark
outputs were changed. The baselines are **lightweight competing implementations** written
for this study. They are not reproductions of published systems such as Qd-tree, Pando or
adaptive zone maps, and no claim is made about those systems.

| Path | Contents |
|---|---|
| `baselines.py` | Grid occupancy index, composite Bloom filters, workload-independent certificate candidates, exact ground-truth helpers |
| `run.py` | Benchmark: the index-only track, the end-to-end track, the budget sweep, the workload shift and the scalability check |
| `analyze.py` | Tables, graphs and aggregate CSVs from a run directory |
| `../tests/test_comparative.py` | Correctness tests for the baselines (part of the full suite) |
| `results/` | Measured outputs of the reported run: tables, figures, raw CSV and JSON |
| `REPORT.md`, `SUMMARY.md` | Research report and presentation summary |

## Reproduce

```bash
.venv/bin/python -m pip install -e '.[test,plot]'
.venv/bin/python -m pytest -q                                        # full suite
# Inputs: HANDOVER.md §2 (1M correlated/independent, NYC Taxi, synthetic 100MB–1GB)
.venv/bin/python -m comparative.run --output results/comparative-<date>      # ~20 min
MPLCONFIGDIR=/tmp/mpl .venv/bin/python -m comparative.analyze results/comparative-<date> --out comparative/results
```

Options for `comparative.run`:

| Option | Effect |
|---|---|
| `--budgets 16 32 64 96 128 256` | Budgets in KiB |
| `--repeats 3` | Repetitions at 96 KiB |
| `--sweep-repeats 1` | Repetitions at the other budgets |
| `--skip main shift scale` | Skip stages |
| `--workloads ...` | Restrict the main stage, for smoke runs |
| `--scale 100MB 500MB 1GB` | Scalability inputs |

The run refuses a non-empty output directory, and it refuses any changed historical
dataset.

## Baselines

| ID | Name | Implementation |
|---|---|---|
| A | Min/max zone maps | Parquet row-group statistics through the native `plan_indexed(..., None)`. This is the same pruning every other variant also applies. |
| B | Composite Bloom | Per-row-group Bloom filter over the hashed tuple of the training workload's columns. Details below. |
| C | Grid occupancy | Fixed multidimensional grid with one occupancy bitset per row group. Details below. |
| D | Workload-independent certificates | CertSkip's own verification and greedy selection over fixed tilings of the column domains. Details below. |
| E | Static CertSkip | `prepare_phase3` + `pack_phase3` on the training workload, with Phase 3's default `refined` candidates. No refresh. |
| F | Adaptive CertSkip | `Phase3CertSkip` with defaults (epoch 20, window 40). Track 1 uses `bypass=False`; track 2 uses every default. |
| G | Native DuckDB | One persistent connection and view; `SELECT * … WHERE <same predicate>`. |

**B — Composite Bloom.**
- Hashing: deterministic splitmix64 with seed 71 and double hashing.
- Sizing: bits are allocated to each row group in proportion to its distinct keys, and
  k = round(m/n · ln 2), capped at 12.
- Queries it accelerates:
  - equality on every filter column;
  - finite integer ranges, by enumeration up to 64 combinations.
- Anything else (open or large ranges, missing columns) falls back to min/max only. The
  fallback reason is recorded per query.
- The false-positive rate is measured with random absent keys.

**C — Grid occupancy.**
- Cells are equi-width (integer-aligned) or quantile, with a NULL cell per dimension.
- A row group is skipped only if every cell that intersects the query is empty in it.
- Choosing the resolution and boundary type:
  1. Consider every (kind, cells per dimension ∈ {2, …, 512}) that fits the budget.
  2. Pick the one with the highest pruning on the **training** queries.
  3. Break ties in favour of the smaller structure.
- Evaluation queries are never used to choose boundaries or resolution.

**D — Workload-independent certificates.**
- Candidates are the tiles of the observed column domains at 4×4, 8×8, 16×16 and 32×32.
  Each tile is observed once, a uniform prior. No query predicates are used.

**Memory charged:**
- grid: bitsets + boundaries + a 64 B header + 16 B per dimension;
- Bloom: bits + per-group offsets, sizes and k + header;
- static certificates: the native compiled index;
- adaptive: the session's full `resident_bytes`, which includes the proof cache, the
  reader-footer pool and a reserve.

Temporary construction memory is not charged; build time is reported.

## Fairness protocol

- **Track 1 (index only):** each index only chooses the surviving row groups. All of them
  run through the same native executor (`Reader.execute_selected`, with predicate-first,
  sparse and batched reading), with no bypass.
- **Track 2 (end-to-end):** DuckDB; static CertSkip with `execute_fast` and the bypass on
  a borrowed connection; adaptive CertSkip with all defaults.

**Applied to every variant:**
- The same files, queries, result semantics and budgets.
- A warm OS page cache.
- Variant order shuffled per query with a seeded random generator.
- Training and evaluation queries are disjoint.
- Every result is compared with DuckDB as a row multiset.
- Every skipped row group of the index-only variants is checked against exact
  per-group ground truth.
