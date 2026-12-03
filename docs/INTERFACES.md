# Shared interface contract - core finalization

Reviewed against implementation base `690c93e`; Suchir's handoff adds documentation
and executable demonstrations without changing the engine API.

## Public Python API

Import these from `certskip`; private names and `_native` are implementation APIs.

| Entry point | Contract |
| --- | --- |
| `Interval(lower=None, upper=None, lower_closed=True, upper_closed=True)`; `Interval.eq(value)` | At least one bound; nonempty integer interval or string/boolean equality. |
| `Region.of(**terms)`; `Region()` | AND of named intervals; empty region matches all rows. `to_dict()` / `from_dict()` serialize bounds. |
| `Workload()`; `observe(query, frequency=1)`; `snapshot()` | Positive integer frequency; snapshot is `(Region, frequency)` pairs. |
| `build_index(paths, workload, memory_budget=10485760, candidate_limit=1000, **options)` | Returns a verified `CertificateIndex`. |
| `build_index_report(paths, workload, memory_budget=10485760, candidate_limit=1000, *, policy="overlap", batch_size=65536, candidate_strategy="queries")` | Returns `BuildResult(index, stats)`. Policies: `overlap`, `frequency`; strategies: `queries`, `merged`. |
| `execute(paths, query, index=None, workload=None)` | Returns `QueryResult(table, stats)`; optional workload observes successful query. Result order is unspecified; duplicates retained. |
| `execute_sql(paths, sql)` | Returns Arrow table; single SELECT referencing `certskip_input`; ordinary DuckDB path without certificate metrics or learning. |
| `CertSkip(paths, *, memory_budget=10485760, epoch_size=1000, window_size=5000, candidate_limit=1000, candidate_strategy="merged", policy="overlap", batch_size=65536)` | Serialized adaptive session. `train(workload)` and `refresh()` return BuildResult; `execute(query)` returns QueryResult; `execute_sql(sql)` returns Arrow table. |
| `save_index(index, path)`; `load_index(path, paths, memory_budget=10485760, *, batch_size=65536, max_records=100000)` | Atomic JSON persistence; loading re-verifies proposals and recomputes costs. |
| `save_workload(workload, path)`; `load_workload(path)` | Versioned JSON; load returns Workload. |

`CertificateIndex.memory_bytes` includes shallow object and packed bytes;
`len(index)` counts records. `certificates()` streams decoded records. Treat
`_payload` as private trusted state: never populate it from unverified input.
Session `index`, `workload`, `last_build` and `refresh_count` expose current state.
A refresh happens before the next typed query after `epoch_size` successes;
failed refresh retains prior index and pending history and raises. Training resets
pending count but does not insert the training workload into the recent window.

## C++ and pybind boundary

Sources: `cpp/model.hpp`, `cpp/reader.hpp`, `cpp/bindings.cpp`.

| Native entry point | Contract |
| --- | --- |
| `bool covers(const Region& certificate, const Region& query)` | True only when one entire certificate contains the query. Python `_native.covers(outer_dict, inner_dict)`. |
| `std::vector<size_t> select(const std::vector<size_t>& costs, const std::vector<std::map<size_t,double>>& benefits, size_t budget, bool account_overlap=true)` | Returns candidate indices in greedy order. Costs positive, benefits finite/nonnegative, equal candidate counts. `_native.select` has the same four arguments. |
| `Reader(int fd)` | Duplicates an open snapshot descriptor; lifetime owns its duplicate. Python `_native.Reader(fd)`. |
| `Reader::read(int group)` | Arrow Table for one row group; exposed as `read_row_group(group)`. |
| `Reader::verify(int group, const std::vector<Region>& regions, int64_t batch_size=65536)` | Boolean per candidate: true means exact absence. Python `verify(group, region_dicts, batch_size=65536)`. |
| `verify_batch(const arrow::RecordBatch&, const std::vector<Region>&)` | Internal batch absence check; not directly exposed to Python. |

Native region dictionaries contain `lower`, `upper`, `lower_closed`, `upper_closed`
for each column. Python validates against the Arrow schema before crossing the
boundary. Reader verification and reads release the GIL; selector/containment do not.

## Predicates, file identity and error behavior

Signed/unsigned Arrow integers support open, closed and one-sided intervals;
Arrow string and boolean columns support equality. NULL never satisfies a bounded
comparison. Literal type and width must match the schema; overflow fails. Names
must uniquely identify top-level fields. Floats, timestamps, OR and general SQL
are not inferred as certificates: callers explicitly use `execute_sql`.
Malformed typed predicates raise rather than silently changing their meaning.

Canonical resolved paths and `(device, inode, size, mtime_ns, ctime_ns)` bind proofs.
Build/query hold open descriptors and check versions on successful completion.
Detected mutation raises `FileChangedError`; callers must discard the operation.
Missing/stale/inapplicable proofs allow ordinary reads. Persisted matching tokens
are insufficient: loading rescans regions. Malformed/disallowed-path persistence
can raise; stale records and disproved regions are omitted.

Scope is immutable local files, reliable filesystem identity/timestamps, and
atomic replacement. No in-place concurrent writing, content-hash identity,
remote storage or cross-file transactional snapshot. SQL fallback uses DuckDB's
own file reads, not the descriptor wrapper. Typed multi-file reads require a
common Arrow schema.

## Frozen comparison definitions

| Method | Ordinary pruning | Certificate policy | Training/refresh |
| --- | --- | --- | --- |
| B0 | Yes | None | None |
| B1 | Yes | Overlap-aware | Initial workload only; fixed through shift |
| B2 | Yes | Frequency-only, no overlap deduction | Each supplied phase workload |
| B3 | Yes | Overlap-aware marginal benefit | Each supplied phase workload |
| DuckDB | Native DuckDB behavior | None | Separate native Parquet SQL reference |

B0 is the matched Arrow-to-DuckDB adapter with ordinary integer min/max and
all-null pruning, not an unpruned scan. B2/B3 in `experiments.py` are offline
refreshes before timing each phase. They are not measurements of online
`CertSkip` convergence. Existing benchmark uses query candidates, while the
adaptive session defaults to merged candidates. Keep this distinction explicit.
Bloom-pair baseline and expanded experiments remain their respective owners' work.

## Metric definitions

`BuildStats`: `candidates`, `row_groups_verified`, `certificates_verified`,
`certificates_selected`, `index_bytes`, `verification_seconds`,
`selection_seconds`, `total_seconds`, `policy`. Verification time includes
preparation, metadata, proposal construction and coverage construction. Selection
time includes native selection and packed payload assembly. Build buffers are
outside index memory accounting.

`QueryStats`: `row_groups_read`, `row_groups_skipped`,
`estimated_bytes_skipped`, `row_groups_skipped_by_statistics`,
`row_groups_skipped_by_certificates`, `estimated_bytes_read`, `elapsed_seconds`,
`pruning_seconds`, `read_seconds`. Ordinary skips take precedence; skip categories
are disjoint. Estimated bytes sum all compressed column chunks, excluding footers;
they are not physical I/O measurements. Read time covers Arrow row-group reads;
pruning time covers certificate lookup and group decisions. They are portions of
elapsed time, which also includes setup, execution and output materialization.

Benchmark sample time wraps execution; correctness comparison is outside it.
Warmup is excluded. p50 is median; p95 uses nearest-rank `ceil(.95*n)-1` on sorted
samples pooled across phase queries. Build/refresh costs are separate; B1's build
metadata repeats across phases and must not be summed as repeated construction.
DuckDB adapter counters are unavailable (`null`), not zero. B0/DuckDB report zero
index bytes. Compare actual index bytes and equal configured budgets for indexed
methods; memory budget is not a total process-memory limit.
