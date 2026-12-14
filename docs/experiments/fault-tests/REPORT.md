# Version-invalidation fault tests

Run `results/fault-tests-20261213` (copied to [measured/](measured/)).

```bash
.venv/bin/python -m examples.fault_tests --output results/fault-tests-20261213 --trials 20
```

## Setup

- **Session:** `Phase3CertSkip` with a 96 KiB budget and the `queries` candidate
  strategy.
- **Data:** a correlated base file of 40 row groups × 2,500 rows. Every 5th group is
  independent.
- **Workload:** trained on the 12 high-overlap templates, which then prune 384 of 480
  query-groups (80%).
- **Faults:** each fault either inserts rows into certified-empty regions or renumbers
  row groups, so applying a stale certificate would return a wrong result.
- **Checks:** every query is compared with a DuckDB full scan of the current file.
  Automatic refresh is disabled until an explicit re-verification, so queries made
  after the fault run against the stale index.

## Results

| Scenario | Observed outcome after fault | Wrong results | Stale certificate skips | Re-verification | After re-verification |
|---|---|---:|---:|---:|---|
| Row groups appended in place (same inode) | Version token changed (size, mtime, ctime); queries ran without certificates | 0 / 12 | 0 | 9.4 ms | 386 skips, 0 wrong |
| Raw bytes appended after footer | Fail closed: every query and refresh raised "Parquet magic bytes not found" | 0 (12 errors) | 0 | 0.3 ms (raised) | still raises; no result returned |
| Rewritten with same name (atomic rename) | New inode, so token changed; queries ran without certificates | 0 / 12 | 0 | 4.7 ms | 7 skips (new data is mostly unprunable), 0 wrong |
| Row group removed (groups renumbered) | Token changed; queries ran without certificates | 0 / 12 | 0 | 8.6 ms | 384 skips, 0 wrong |
| Schema changed (y → string) | Fail closed: TypeError "Unsupported predicate type for y" on every query and refresh | 0 (12 errors) | 0 | 0.4 ms (raised) | still raises |
| Replaced during adaptive refresh (20 trials) | 18 trials: refresh raised `FileChangedError`, nothing published. 2 trials (replacement after the final snapshot check): refresh completed with an index keyed to the old version, which was never applied | 0 / 240 | 0 | 23.8 ms (median) | 1,400 skips, 0 wrong |

**Re-verification against build.** A full build is 7.5–7.9 ms on the 40-group file and
58 ms on the 400-group file. Re-verification costs about the same as a build: 4.7–9.4 ms
and 23.8 ms. The 400-group re-verification is faster than its build because cached
proofs for unchanged regions are reused (correctly, since the cache key includes the
version).

**Conclusion.**
- Across 5 single-fault scenarios and 20 refresh races there were 0 wrong results and
  0 stale certificate applications.
- Faults that leave a valid file make the system fall back to uncertified reads.
- Faults that invalidate the file or the predicate's type fail closed with an error.
- Not tested: an adversary who rewrites a file in place while restoring all five token
  fields. ctime cannot be set from user space; a filesystem that does not update ctime
  would break this assumption.
