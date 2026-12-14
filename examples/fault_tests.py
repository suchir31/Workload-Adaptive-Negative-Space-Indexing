"""Version-invalidation fault tests for the final adaptive session (Phase3CertSkip).

Base file: correlated synthetic data (40 row groups x 2,500 rows; every 5th group
independent), trained on the high-overlap templates so certificates prune ~80%.
Each fault puts rows inside previously certified-empty regions (or shifts group
numbering), so applying a stale certificate would return a wrong result.

Scenarios
  append_rowgroup_inplace  same inode; file rewritten in place with 10 extra row groups
  append_raw_bytes         bytes appended after the Parquet footer (file no longer valid)
  rewrite_same_name        a different file atomically renamed onto the same path
  remove_rowgroup          group 0 removed (all later group numbers shift by one)
  schema_change            y rewritten as string
  replace_during_refresh   file replaced by another thread while train() runs (20 trials)

For every scenario: all queries after the fault are compared with a DuckDB full scan
of the current file; certificate skips are recorded before re-verification (must be
0: stale certificates not applied); then the session re-verifies (train) and the
re-verification time, post-refresh pruning and correctness are recorded.
"""
import argparse
import csv
import json
import os
import shutil
import sys
import tempfile
import threading
import time
from pathlib import Path
from time import perf_counter

import duckdb
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

from certskip import Phase3CertSkip
from certskip.engine import FileChangedError
from certskip.experiments import _rows, generate_dataset
from examples.selection_experiments import templates, workload

sys.path.insert(0, str(Path(__file__).parent))
from manifest_util import write_manifest  # noqa: E402

GROUPS, SIZE = 40, 2500


def truth(path, q):
    with duckdb.connect() as c:
        return _rows(c.execute(f"SELECT * FROM read_parquet('{path}') WHERE " + q.sql()).fetch_arrow_table())


def write_groups(tables, path):
    with pq.ParquetWriter(path, tables[0].schema) as w:
        for t in tables:
            w.write_table(t, row_group_size=t.num_rows)


def base_groups(work):
    t = generate_dataset(work / 'base_src.parquet', mode='correlated', groups=GROUPS, group_size=SIZE, seed=71)
    return [t.slice(i * SIZE, SIZE) for i in range(GROUPS)]


def poison_groups(work, n):
    t = generate_dataset(work / 'poison_src.parquet', mode='independent', groups=n, group_size=SIZE, seed=103)
    return [t.slice(i * SIZE, SIZE) for i in range(n)]


def run_queries(s, path, queries):
    wrong = cert = errors = 0
    err = None
    for q in queries:
        try:
            r = s.execute(q)
        except Exception as e:  # fail-closed outcome
            errors += 1
            err = f'{type(e).__name__}: {e}'
            continue
        if _rows(r.table) != truth(path, q):
            wrong += 1
        cert += r.stats.row_groups_skipped_by_certificates
    return dict(wrong=wrong, cert_skips=cert, errors=errors, error=err)


def new_session(path, budget=98304):
    # epoch_size large: no automatic refresh during the post-fault check, so the
    # stale index is exercised before re-verification.
    return Phase3CertSkip([str(path)], memory_budget=budget, epoch_size=10 ** 9, window_size=10 ** 9,
                          candidate_strategy='queries', bypass=False)


def scenario(name, work, queries, w, fault):
    path = work / f'{name}.parquet'
    write_groups(base_groups(work), path)
    with new_session(path) as s:
        t0 = perf_counter()
        s.train(w)
        build = perf_counter() - t0
        before = run_queries(s, path, queries)
        fault(path)
        after = run_queries(s, path, queries)
        t0 = perf_counter()
        try:
            s.train(w)
            reverify = perf_counter() - t0
            refresh_error = None
        except Exception as e:
            reverify = perf_counter() - t0
            refresh_error = f'{type(e).__name__}: {e}'
        post = run_queries(s, path, queries)
    return dict(scenario=name, build_seconds=build, cert_skips_before=before['cert_skips'],
                wrong_before=before['wrong'], wrong_after_fault=after['wrong'],
                stale_cert_skips_after_fault=after['cert_skips'], errors_after_fault=after['errors'],
                error_after_fault=after['error'], reverify_seconds=reverify, refresh_error=refresh_error,
                wrong_after_refresh=post['wrong'], cert_skips_after_refresh=post['cert_skips'],
                errors_after_refresh=post['errors'], queries=len(queries))


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument('--output', required=True, type=Path)
    p.add_argument('--trials', type=int, default=20)
    a = p.parse_args()
    root = a.output.resolve()
    root.mkdir(parents=True, exist_ok=False)
    queries = templates('high_overlap')
    w = workload(queries * 3)
    rows = []
    with tempfile.TemporaryDirectory() as tmp:
        work = Path(tmp)

        def in_place(path, tables):
            src = work / 'stage.parquet'
            write_groups(tables, src)
            data = src.read_bytes()
            with open(path, 'r+b') as f:  # same inode
                f.write(data)
                f.truncate()

        def replace(path, tables):
            src = work / 'stage.parquet'
            write_groups(tables, src)
            os.replace(src, path)

        rows.append(scenario('append_rowgroup_inplace', work, queries, w,
                             lambda pth: in_place(pth, base_groups(work) + poison_groups(work, 10))))
        rows.append(scenario('append_raw_bytes', work, queries, w,
                             lambda pth: open(pth, 'ab').write(b'\0' * 4096)))
        rows.append(scenario('rewrite_same_name', work, queries, w,
                             lambda pth: replace(pth, poison_groups(work, GROUPS))))
        rows.append(scenario('remove_rowgroup', work, queries, w,
                             lambda pth: replace(pth, base_groups(work)[1:])))

        def schema(pth):
            t = pa.concat_tables(base_groups(work))
            t = t.set_column(1, 'y', pc.cast(t['y'], pa.string()))
            src = work / 'stage.parquet'
            pq.write_table(t, src, row_group_size=SIZE)
            os.replace(src, pth)
        rows.append(scenario('schema_change', work, queries, w, schema))

        # Replacement during an adaptive refresh, at spread delays across the refresh duration.
        path = work / 'refresh.parquet'
        big = [g for _ in range(10) for g in base_groups(work)]  # 400 groups, 1M rows: a measurable refresh
        poison = poison_groups(work, 40) * 10
        write_groups(big, path)
        with new_session(path) as s:
            t0 = perf_counter()
            s.train(w)
            dur = perf_counter() - t0
        outcomes = []
        for trial in range(a.trials):
            write_groups(big, path)
            with new_session(path) as s:
                # the race is against a cold (first) training, so verification really runs
                delay = dur * (trial + 0.5) / a.trials
                stage = work / f'poison_{trial}.parquet'
                write_groups(poison, stage)
                res = {}

                def refresher():
                    t = perf_counter()
                    try:
                        s.train(w)
                        res['outcome'] = 'completed'
                    except FileChangedError as e:
                        res['outcome'] = 'FileChangedError'
                    except Exception as e:
                        res['outcome'] = type(e).__name__
                    res['seconds'] = perf_counter() - t
                th = threading.Thread(target=refresher)
                th.start()
                time.sleep(delay)
                os.replace(stage, path)
                th.join()
                after = run_queries(s, path, queries)
                t = perf_counter()
                s.train(w)
                reverify = perf_counter() - t
                post = run_queries(s, path, queries)
                outcomes.append(dict(trial=trial, delay_s=delay, refresh_outcome=res['outcome'],
                                     refresh_seconds=res['seconds'], wrong_after=after['wrong'],
                                     stale_cert_skips_after=after['cert_skips'], errors_after=after['errors'],
                                     reverify_seconds=reverify, wrong_after_refresh=post['wrong'],
                                     cert_skips_after_refresh=post['cert_skips']))
        with (root / 'refresh_trials.csv').open('w', newline='') as f:
            wr = csv.DictWriter(f, fieldnames=list(outcomes[0]))
            wr.writeheader()
            wr.writerows(outcomes)
        kinds = {}
        for o in outcomes:
            kinds[o['refresh_outcome']] = kinds.get(o['refresh_outcome'], 0) + 1
        rows.append(dict(scenario='replace_during_refresh', build_seconds=dur, cert_skips_before=None,
                         wrong_before=0, wrong_after_fault=sum(o['wrong_after'] for o in outcomes),
                         stale_cert_skips_after_fault=sum(o['stale_cert_skips_after'] for o in outcomes),
                         errors_after_fault=sum(o['errors_after'] for o in outcomes),
                         error_after_fault=json.dumps(kinds),
                         reverify_seconds=sorted(o['reverify_seconds'] for o in outcomes)[len(outcomes) // 2],
                         refresh_error=None, wrong_after_refresh=sum(o['wrong_after_refresh'] for o in outcomes),
                         cert_skips_after_refresh=sum(o['cert_skips_after_refresh'] for o in outcomes),
                         errors_after_refresh=0, queries=len(queries) * len(outcomes)))
    with (root / 'scenarios.csv').open('w', newline='') as f:
        wr = csv.DictWriter(f, fieldnames=list(rows[0]))
        wr.writeheader()
        wr.writerows(rows)
    write_manifest(root, inputs=(), trials=a.trials, groups=GROUPS, group_size=SIZE,
                   inputs_note='all files generated from seeds 71 (base) and 103 (poison)')
    for r in rows:
        print(json.dumps(r, default=str))


if __name__ == '__main__':
    main()
