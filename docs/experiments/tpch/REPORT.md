# Correlated TPC-H lineitem benchmark (SF1)

Run `results/tpch-sf1-20261213` (copied to [measured/](measured/)). Commit fa11ff4,
Apple M5, warm cache, 5 repetitions, 96 KiB budget, 4,000 timed queries. Every result
matched DuckDB.

```bash
.venv/bin/python -m examples.tpch_benchmark --output results/tpch-sf1-20261213 --sf 1 --repeats 5
```

## Data

- `lineitem` from DuckDB's tpch extension, `dbgen(sf=1)`: 6,001,215 rows. The
  extension was installed with `INSTALL tpch`.
- Written by pyarrow in 121 row groups of 50,000 rows, as in the NYC study, about
  245 MB each.

Adaptations, applied to every variant including DuckDB:
- The three DATE columns are stored as INT32 days since 1970-01-01, because the
  predicate language supports integers but not DATE.
- DECIMAL columns are stored as DOUBLE.

| Layout | Order | SHA-256 |
|---|---|---|
| shipdate | `l_shipdate, l_orderkey, l_linenumber` (as requested) | 59e3f510…c926 |
| natural | dbgen order, `l_orderkey, l_linenumber` | 1a5416a5…ae97 |

**Correlation.** Measured on the data: `receiptdate − shipdate ∈ [1, 30]` and
`commitdate − shipdate ∈ [−91, 89]`.

## Workload

There are 48 training boxes and 100 evaluation boxes. Each evaluation box is a distinct
sub-box of a training box, and the two sets do not overlap.

| Family | Predicate | Count | Rows |
|---|---|---:|---|
| late_receipt | S ∈ [D, D+w], R ≥ D+w+31 | 29 | 0 (jointly empty) |
| early_receipt | S ∈ [D, D+w], R ≤ D | 23 | 0 (jointly empty) |
| late_commit | S ∈ [D, D+w], C ≥ D+w+90 | 24 | 0 (jointly empty) |
| match | S ∈ [D, D+w], R ∈ [D+5, D+w+20] | 24 | > 0 |

Here S is shipdate, R is receiptdate and C is commitdate.

## Results

**Variants.**
- **off:** `execute_fast` with an empty index, so native min/max pruning only.
- **on:** the trained Phase 3 index.
- **on+bypass:** the same index with the default cost-aware DuckDB bypass. The bypass
  never fired, because the file is below 256 MiB.
- **DuckDB:** a reused connection and view.

| Layout | Family | Variant | p50 ms | p95 ms | Row groups skipped % | by min/max % | by certificates % | MB read / query |
|---|---|---|---:|---:|---:|---:|---:|---:|
| shipdate | jointly empty (76) | off | 0.05 | 0.19–0.20 | 100.0 | 100.0 | 0.0 | 0 |
| | | on | 0.05 | 0.20 | 100.0 | 100.0 | 0.0 | 0 |
| | | DuckDB | 4.03–4.04 | 4.68–4.86 | — | — | — | — |
| | match (24) | off | 9.49 | 19.47 | 98.1 | 98.1 | 0.0 | 4.6 |
| | | on | 9.47 | 19.89 | 98.1 | 98.1 | 0.0 | 4.6 |
| | | DuckDB | 9.64 | 16.82 | — | — | — | — |
| natural | late_receipt | off / on / DuckDB | 10.48 / **0.05** / 8.34 | 12.03 / 0.20 / 9.37 | 0 / **100** / — | 0 | 0 / 100 | 246.2 / 0 |
| | early_receipt | off / on / DuckDB | 10.58 / **0.05** / 8.29 | 12.39 / 0.20 / 9.16 | 0 / **100** / — | 0 | 0 / 100 | 246.2 / 0 |
| | late_commit | off / on / DuckDB | 10.95 / **0.05** / 8.39 | 11.88 / 0.20 / 9.18 | 0 / **100** / — | 0 | 0 / 100 | 246.2 / 0 |
| | match | off / on / DuckDB | 282.84 / 283.45 / **240.05** | 313.53 / 345.64 / 388.14 | 0 / 0 / — | 0 | 0 | 246.2 |

In the shipdate rows, ranges such as 4.03–4.04 are the span over the three empty
families. Full rows, including on+bypass, are in `measured/summary.csv`.

**Build and break-even** (median of 5 builds; break-even uses mean per-query time over
all 100 queries):

| Layout | Proofs | Index bytes | Build s | Mean ms: off / on / DuckDB | Break-even vs off | Break-even vs DuckDB |
|---|---:|---:|---:|---|---:|---:|
| shipdate | 35 | 27,960 | 0.02 | 2.68 / 2.65 / 5.68 | no measurable gain (0.03 ms, noise) | n/a: off is already faster than DuckDB |
| natural | 4,356 | 31,728 | 0.62 | 77.13 / 69.46 / 68.33 | 82 queries (81.4) | never on this mix |

## Findings

1. **Shipdate-sorted layout: certificates add nothing.**
   - Sorting by shipdate makes each row group span about 21 shipdate days, so receipt
     and commit dates are clustered too.
   - Per-column min/max excluded every row group for all 76 jointly empty queries, so
     certificates skipped 0 groups.
   - Analytically, a jointly empty box above or below the band can pass min/max only
     in row groups that straddle its shipdate edge, at most about 1–2 of 121. None of
     the evaluation boxes did.
2. **Natural (orderkey) layout: certificates remove the whole scan for jointly empty
   queries.**
   - Every group's min/max spans the full date range, so min/max prunes nothing.
   - Certificates skip 100% of row groups for all 76 jointly empty queries. p50 is
     0.05 ms, against 10.5–11.0 ms with certificates off and 8.3–8.4 ms for DuckDB.
   - The index is 31.7 KB: 4,356 (region, row group) proofs as compressed bitmaps.
3. **Matching queries get no pruning, and DuckDB is faster on them.**
   - Natural layout: 240 ms for DuckDB against 283 ms for CertSkip at p50, so DuckDB is
     about 18% faster.
   - Over the whole 76/24 mix, mean latency is 69.5 ms for CertSkip against 68.3 ms for
     DuckDB, so CertSkip never breaks even against DuckDB.
   - Against certificates off it breaks even at query 82 (624 ms build / 7.67 ms saved per query = 81.4).
4. **The bypass did not activate.** The file is below 256 MiB, so on+bypass equals on.

## Limitations

- SF10 was not run because of time.
- Single machine, warm cache.
- Dates are stored as integers.
- The query mix (76% jointly empty) is chosen, not taken from a real trace.
