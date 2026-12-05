# Execution optimizations: what changed

Scope: the query execution path only. Greedy selection, certificate verification, the
memory-budget semantics and every historical artifact are unchanged. Each optimization
is a separate switch on `execute_fast()` and `Phase3CertSkip`, so the previous behaviour
can always be reproduced for ablations.

| Switch (`execute_fast` / `Phase3CertSkip`) | Default | Off reproduces |
|---|---|---|
| `late_materialize` | `True` | The previous single native call (`Reader.execute_indexed`) |
| `sparse_decode` | `True` | Whole-column-chunk decoding of non-predicate columns |
| `batched` | `True` | One read call per surviving row group |
| `bypass` (`BypassPolicy`, `True`, `False`) | `execute_fast`: off; `Phase3CertSkip`: on | Always the certificate path |
| `connection` (`execute_fast`) | `None` | Bypass opens and closes a fresh DuckDB connection |

The original adapter (`engine.execute`, with or without `connection=`), `CertSkip`,
`OptimizedCertSkip` and the CLI are untouched.

## 1. Query execution

- **Planning separated from reading.** `Reader.plan_indexed()` returns the surviving row
  groups and pruning counters (statistics + certificate bitmap lookup) without reading
  data, in ~10 µs. The bypass decision uses it.
- **Predicate-first reads with zero-copy row selection.** `Reader.execute_selected()`
  reads only the predicate columns for surviving groups, evaluates the conjunction per
  row group in parallel on zero-copy slices, and then fetches the remaining columns only
  for groups that contain a match, taking just the matching rows. The previous path did
  this too, but combined and copied each group's columns before filtering. `Take` on a
  chunked table in Arrow 19 concatenates every chunk first, so the new path takes per
  chunk.
- **Sparse decoding.** For flat `int32`/`int64`/`float`/`double` columns whose Arrow type
  equals the Parquet physical type (nullable allowed), matching rows are decoded directly
  with Parquet `Skip()`/`ReadBatch()`, one parallel task per (row group, column). Pages
  are still decompressed, but whole chunks are no longer materialized into Arrow arrays
  to keep a few rows. Other types (strings, booleans, timestamps, narrow or unsigned
  integers, nested) use the Arrow reader plus the per-chunk take.
- **Equivalent semantics.** The result is the same row multiset in the same file order
  and with the file's exact Arrow schema. Tests compare every switch combination with
  the original native path and DuckDB.
- **Pushdown.** Predicate pushdown is the predicate-first read plus statistics and
  certificate pruning. Projection pushdown is not applicable, because the `Region`
  interface always returns every column (`SELECT *`). The sparse decoder is the
  equivalent saving for non-predicate columns.

## 2. Row-group reading

- One batched `ReadRowGroups` call per column set remains the default. `batched=False`
  issues one call per row group for comparison. Certified-empty and statistics-excluded
  groups are never read, and groups without a predicate match never have their
  non-predicate columns read.
- Parallelism: Arrow parallelizes the batched read across columns, predicate evaluation
  runs in parallel across row groups, and sparse decoding runs in parallel across
  (row group, column) tasks. The reader is created once per file version and reused
  through the version-checked `ReaderPool`. There is one Python→C++ call to plan and one
  to execute per file.

## 3. Cost-aware bypass

`BypassPolicy.choose()` runs after planning and before any data is read:

- CertSkip cost ≈ surviving compressed bytes ÷ 22 GB/s.
- DuckDB cost ≈ bytes left after DuckDB's own min/max pruning ÷ 30 GB/s, plus 5 ms
  when no reusable connection is supplied.
- Scans under 256 MiB always stay native: DuckDB's fixed cost exceeds its per-byte
  advantage there, as measured below.
- The chosen path and reason are recorded per query in
  `stats.execution_path`/`stats.path_reason`: `pruning_pays`, `native_scan_cheaper`,
  `below_bypass_size`, `no_certificate_coverage`, `insufficient_pruning` or
  `bypass_disabled`. `stats.decision_seconds` gives the decision's own cost, and
  `stats.planned_certificate_skips` what certificates would have removed.
- The constants are measured on one machine (Apple M-series, warm cache) and are
  configurable. They are estimates, not guarantees.

**Safety.** The bypass runs inside the same snapshot scope. The file version is captured
before planning and re-checked after DuckDB finishes, and a change raises
`FileChangedError`. A borrowed connection gets a unique temporary view that is always
dropped; caller relations are untouched and the connection is never closed. DuckDB
output is cast to the file's Arrow schema when the two differ.

**Session (`Phase3CertSkip`).** `bypass=True` by default. The session lazily owns one
DuckDB connection, adds `close()` and context-manager support, and refuses queries after
close. Queries on either path enter the causal workload window. The existing epoch-level
auto-bypass, which stops refreshing when certificates prune nothing and probes only on
drift or every `probe_interval` epochs, now feeds on *planned* certificate skips. A
query that DuckDB executed therefore no longer looks like lost coverage. The DuckDB
connection and its buffers are outside the certificate memory budget, as for
`CertSkip(reuse_connection=True)`.

## Build fix found while profiling

`CMakeLists.txt` had no default build type, so the documented
`cmake -S . -B build/cmake` produced an **unoptimized** `_native` module and wrote it
into `certskip/` in place. That made native execution roughly 1.4× slower: 1 GB took
about 67 ms instead of 47 ms on the same code. The project now defaults to `Release`.
The `setup.py`/`pip install -e .` build was already optimized. Every measurement in
the report uses the optimized build.
