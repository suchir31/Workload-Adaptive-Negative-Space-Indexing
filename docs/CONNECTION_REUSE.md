# CLI entry point and optional DuckDB connection reuse

The original `engine.execute()` created a new DuckDB connection on every call.
Phase 3 already provides native Arrow filtering through `execute_fast()` and
`Phase3CertSkip`; it does not need a DuckDB connection for typed queries. Its
benchmark scripts already compare fresh and reused native DuckDB connections.
Those implementations, adaptive policies, and experimental artifacts are unchanged.

This fix adds:

- The `__main__` guard in `certskip/cli.py`, enabling `python -m certskip.cli`.
- `execute(..., connection=None)`: a keyword-only borrowed connection. Omitting it
  retains fresh connection ownership and cleanup. Existing positional arguments work.
- `CertSkip(..., reuse_connection=True)`: lazy connection ownership for the original
  session's typed-query path. The default remains `False` to preserve existing
  behavior and independently benchmark fresh connections.
- Explicit, idempotent `close()` and context-manager support for `CertSkip`.
- The same opt-in `reuse_connection=True` for the adaptive `OptimizedCertSkip` session,
  which previously accepted the flag but ignored it; its `execute()`/`train()` now also
  refuse a closed session. Results and adaptive decisions are identical with and without
  reuse ([final validation](experiments/final/validation.json)).
- Per-query stream unregister/close, including registration and execution failures.
  Borrowed connections use unique relation names and are never closed by CertSkip.
  Caller relations, including `certskip_input`, are preserved. Cleanup errors do not
  replace an active query error; cleanup errors after a successful query propagate.

Snapshot validation still completes before results or workload observations are
published. Session calls remain serialized by the existing lock. A caller sharing
an external connection must serialize its use and manage its own transactions.
`execute_sql()` and the session SQL fallback keep their existing independent,
fresh-connection behavior. No SQL rewriting or caller transaction management is added.

The certificate budget and accounting are unchanged. DuckDB connections and their
internal allocations were outside the certificate-index budget and remain so;
reuse can retain those allocations longer. This is not a whole-process RAM limit.
Use the context manager or explicitly close the session when finished.

```python
import duckdb
from certskip import CertSkip, execute

# Existing standalone behavior: fresh connection per query.
result = execute(files, query, index=index)

# Caller owns and closes the borrowed connection; the same verified index can be
# used for both paths, including compatible optimized indexes.
with duckdb.connect() as connection:
    result = execute(files, query, index=index, connection=connection)

# The original CertSkip session owns and closes its reusable connection.
with CertSkip(files, memory_budget=8192, reuse_connection=True) as session:
    session.train(training)
    result = session.execute(query)
```

## Commands for Madhurya

From the repository root, using the installed environment:

```sh
.venv/bin/python -m certskip.cli benchmark --help
.venv/bin/python -m certskip.cli benchmark \
  --repeats 5 --groups 20 --group-size 1000 --budgets 2048 8192 \
  --output results/madhurya-cli-new/benchmark.json

# Connection-only comparison: same index, data, query sequence and budget.
# Warm-up/build/connection acquisition are outside steady-state query timing;
# no refresh occurs during this benchmark. Each row is checked against DuckDB SQL.
.venv/bin/python -m examples.connection_benchmark \
  --groups 100 --group-size 10000 --queries 40 --repeats 3 --budget 8192 \
  --output results/madhurya-connections-new/adapter.csv

.venv/bin/python -m pytest -q
.venv/bin/ctest --test-dir build/core-finalization --output-on-failure
```

The connection benchmark reports four independent paths: standalone fresh,
standalone borrowed/reused, session fresh, and session reused. It interleaves them
in seeded shuffled order and writes every sample, query statistic, correctness
flag, and index size to CSV. Its original adapter implementation does not require
the uncommitted adaptive/Phase 3 work.

When Phase 3 is present, retain its existing native comparison separately, writing
to a **new** output directory:

```sh
.venv/bin/python -m examples.phase3_study --phase profile --repeats 5 \
  --output results/madhurya-phase3-profile-new
```

Do not interpret connection reuse as a new Phase 3 native execution algorithm.
The native path already avoids this per-query connection cost.

## Local validation

The final one-million-row, 100-group connection comparison ran three repetitions
of 40 queries per variant (480 checked results). Mean steady-state wall times:

| Path | Mean query time |
|---|---:|
| Standalone fresh | 8.886 ms |
| Standalone reused | 5.731 ms |
| Session fresh | 8.797 ms |
| Session reused | 5.740 ms |

Raw local samples: `results/connection-reuse-new/adapter-final.csv`. These are
full adapter queries on this machine, not Madhurya's connection-plus-`SELECT 1`
microbenchmark; the values need not match that microbenchmark.

The complete working-tree Python suite passed **79 tests**, including Phase 3.
The existing native CTest suite passed **1/1** tests. Regression tests execute real
benchmark commands through both `python -m certskip.cli` and `python -m certskip`;
help, output files, comparison counts, and sample counts are checked. New tests
also cover ownership, caller-relation preservation, empty results, duplicate rows,
failed stream recovery, mutation detection, lock serialization, and explicit cleanup.
