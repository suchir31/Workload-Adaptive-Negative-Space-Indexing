"""Before-versus-after benchmark of the execution optimizations (ablations + native DuckDB).

Every timed result is checked against native DuckDB SQL as a row multiset. Variants run
interleaved in a seeded shuffled order on each repetition. Scenarios per dataset:

- coverage: the Phase 3 index trained on the dataset's workload (certificates prune);
- no_coverage: an empty index, i.e. what independent/random data or an untrained or
  ineffective index gives (only min/max statistics can prune).

Variants (see docs/experiments/performance/REPORT.md):
  original_adapter         engine.execute: per-row-group Arrow stream into a fresh DuckDB connection
  adapter_reused_conn      the same with one reused DuckDB connection
  phase3_original          previous Phase 3 native path (single native call, late_materialize=False)
  late_take_per_group      plan + predicate-first read + take, one read call per row group
  late_take_batched        the same with one batched read call
  sparse_batched           + decode only matching rows of flat numeric columns
  bypass_only              phase3 original reads, plus cost-aware DuckDB bypass (reused connection)
  combined                 sparse_batched + bypass (reused connection)  [new default]
  duckdb_session           native DuckDB, reused connection and view
  duckdb_fresh             native DuckDB, new connection per query
"""
import argparse
import csv
import hashlib
import json
from pathlib import Path
import platform
import random
import statistics
import sys
from time import perf_counter

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq

from certskip import execute, execute_sql
from certskip.experiments import _rows
from certskip.phase3 import (BypassPolicy, NativeIndexWrapper, ReaderPool, execute_fast,
                             pack_phase3, prepare_phase3)
from certskip.optimized import pack as pack_p2, prepare as prepare_p2
from certskip.sysmetrics import capture_io
from examples.phase3_scalability import real_nyc_workload, scale_workload
from examples.selection_experiments import templates, workload as sel_workload

SLOW_ADAPTER_LIMIT = 600 * 1024 * 1024  # adapter variants are 10-20x slower; skip above this


def datasets(args):
    out = []
    for name in args.sizes:
        p = Path(args.data_dir) / f'synth_{name}.parquet'
        if p.exists():
            out.append((f'synth_{name}', p.resolve(), 'scale'))
    nyc = Path(args.nyc)
    if nyc.exists():
        out.append(('nyc_taxi', nyc.resolve(), 'nyc'))
    ind = Path(args.independent)
    if ind.exists():
        out.append(('independent_1M', ind.resolve(), 'independent'))
    return out


def workload_for(kind, path):
    if kind == 'scale':
        return scale_workload()
    if kind == 'nyc':
        return real_nyc_workload(path)
    qs = templates('high_overlap')
    rng = random.Random(71)
    return sel_workload([rng.choice(qs) for _ in range(160)]), qs[:8]


def sha256(path, limit=1 << 26):
    h = hashlib.sha256()
    with open(path, 'rb') as f:
        h.update(f.read(limit))  # first 64 MiB: identity check without hashing GBs
    return h.hexdigest()


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument('--output', required=True, type=Path)
    p.add_argument('--data-dir', default='data/phase3-scale-final')
    p.add_argument('--sizes', nargs='+', default=['10MB', '100MB', '500MB', '1GB'])
    p.add_argument('--nyc', default='data/real/nyc_taxi_60rg.parquet')
    p.add_argument('--independent', default='results/optimization-study/independent-1000000-71.parquet')
    p.add_argument('--repeats', type=int, default=5)
    p.add_argument('--budget', type=int, default=98304)
    args = p.parse_args()
    if args.repeats < 5:
        p.error('At least five repetitions are required')
    root = args.output.resolve()
    root.mkdir(parents=True, exist_ok=True)
    if (root / 'queries.csv').exists():
        p.error('Output already contains measurements; choose a new directory')

    rows, builds, inputs = [], [], []
    started = perf_counter()
    for label, path, kind in datasets(args):
        w, queries = workload_for(kind, path)
        size = path.stat().st_size
        md = pq.ParquetFile(path).metadata
        t0 = perf_counter()
        grouped, gb, *_ = prepare_phase3([str(path)], w, candidate_limit=48, candidate_strategy='queries')
        index, _ = pack_phase3(grouped, gb, args.budget, native_lookup=True, compiled_selection=True)
        builds.append(dict(dataset=label, file_bytes=size, row_groups=md.num_row_groups, proofs=len(index),
                           index_bytes=index.memory_bytes, build_seconds=perf_counter() - t0))
        ix_p2 = None
        if size <= SLOW_ADAPTER_LIMIT:  # Phase 2 compiled index for the original adapter
            cs, bs, *_ = prepare_p2([str(path)], w, 48, 'queries')
            ix_p2, _ = pack_p2(cs, bs, args.budget, compiled=True)
        inputs.append(dict(dataset=label, path=str(path), file_bytes=size, rows=md.num_rows,
                           row_groups=md.num_row_groups, sha256_first_64MiB=sha256(path),
                           queries=[q.to_dict() for q in queries]))
        conn_truth = duckdb.connect()
        conn_truth.read_parquet([str(path)]).create_view('certskip_input')
        truth = {q: _rows(conn_truth.execute('SELECT * FROM certskip_input WHERE ' + q.sql()).fetch_arrow_table())
                 for q in dict.fromkeys(queries)}
        conn_truth.close()
        session = duckdb.connect()
        session.read_parquet([str(path)]).create_view('certskip_input')
        adapter_conn = duckdb.connect()
        bypass_conn = duckdb.connect()
        pool = ReaderPool(max_bytes=4 << 20)
        policy = BypassPolicy()
        empty = NativeIndexWrapper()

        def run(variant, q, ix):
            sql = 'SELECT * FROM certskip_input WHERE ' + q.sql()
            if variant == 'duckdb_session':
                return session.execute(sql).fetch_arrow_table(), None
            if variant == 'duckdb_fresh':
                return execute_sql([path], sql), None
            if variant == 'original_adapter':
                r = execute([path], q, ix)
                return r.table, r.stats
            if variant == 'adapter_reused_conn':
                r = execute([path], q, ix, connection=adapter_conn)
                return r.table, r.stats
            opts = dict(
                phase3_original=dict(late_materialize=False),
                late_take_per_group=dict(sparse_decode=False, batched=False),
                late_take_batched=dict(sparse_decode=False),
                sparse_batched=dict(),
                bypass_only=dict(late_materialize=False, bypass=policy, connection=bypass_conn),
                combined=dict(bypass=policy, connection=bypass_conn),
            )[variant]
            r = execute_fast([path], q, ix, reader_pool=pool, **opts)
            return r.table, r.stats

        variants = ['phase3_original', 'late_take_per_group', 'late_take_batched', 'sparse_batched',
                    'bypass_only', 'combined', 'duckdb_session', 'duckdb_fresh']
        if size <= SLOW_ADAPTER_LIMIT:
            variants += ['original_adapter', 'adapter_reused_conn']
        for scenario, ix in (('coverage', index), ('no_coverage', empty)):
            adapter_ix = ix_p2 if scenario == 'coverage' else None
            for v in variants:  # warm-up, untimed
                run(v, queries[0], ix if not v.endswith(('adapter', 'conn')) else adapter_ix)
            for rep in range(1, args.repeats + 1):
                order = variants[:]
                random.Random(hash((label, scenario, rep)) & 0xffff).shuffle(order)
                for v in order:
                    for qi, q in enumerate(queries):
                        use_ix = adapter_ix if v.endswith(('adapter', 'conn')) else ix
                        t0 = perf_counter()
                        table, st = run(v, q, use_ix)
                        wall = perf_counter() - t0
                        assert _rows(table) == truth[q], (label, scenario, v, qi)
                        rows.append(dict(
                            dataset=label, file_bytes=size, scenario=scenario, repetition=rep,
                            variant=v, query_id=qi, wall_seconds=wall, result_rows=table.num_rows,
                            planning_seconds=getattr(st, 'pruning_seconds', 0.0) if st else 0.0,
                            execution_seconds=getattr(st, 'read_seconds', 0.0) if st else 0.0,
                            decision_seconds=getattr(st, 'decision_seconds', 0.0) if st else 0.0,
                            row_groups_read=st.row_groups_read if st else md.num_row_groups,
                            row_groups_skipped=st.row_groups_skipped if st else 0,
                            certificate_skips=getattr(st, 'planned_certificate_skips',
                                                      st.row_groups_skipped_by_certificates) if st else 0,
                            execution_path=getattr(st, 'execution_path', 'duckdb' if st is None else 'adapter'),
                            path_reason=getattr(st, 'path_reason', ''),
                            index_bytes=(0 if scenario == 'no_coverage' or v.startswith('duckdb') else
                                         (adapter_ix.memory_bytes if v.endswith(('adapter', 'conn')) else ix.memory_bytes)),
                            reader_pool_bytes=pool.memory_bytes, correct=True))
        for c in (session, adapter_conn, bypass_conn):
            c.close()
        print('done', label, f'{perf_counter() - started:.0f}s', flush=True)

    def save(name, data):
        with (root / name).open('w', newline='') as f:
            w = csv.DictWriter(f, fieldnames=list(data[0]))
            w.writeheader()
            w.writerows(data)
    save('queries.csv', rows)
    save('builds.csv', builds)

    # Summary: p50/p95 per dataset x scenario x variant, speedups vs same-run controls.
    groups = {}
    for r in rows:
        groups.setdefault((r['dataset'], r['scenario'], r['variant']), []).append(r)
    summary = []
    for (d, sc, v), rs in groups.items():
        walls = sorted(r['wall_seconds'] for r in rs)
        p95 = walls[min(len(walls) - 1, int(round(0.95 * (len(walls) - 1))))]
        total = rs[0]['row_groups_read'] + rs[0]['row_groups_skipped']
        paths = {}
        for r in rs:
            paths[r['execution_path'] + ':' + r['path_reason']] = paths.get(r['execution_path'] + ':' + r['path_reason'], 0) + 1
        summary.append(dict(
            dataset=d, file_bytes=rs[0]['file_bytes'], scenario=sc, variant=v, samples=len(rs),
            p50_ms=statistics.median(walls) * 1e3, p95_ms=p95 * 1e3, mean_ms=statistics.fmean(walls) * 1e3,
            planning_ms=statistics.median(r['planning_seconds'] for r in rs) * 1e3,
            execution_ms=statistics.median(r['execution_seconds'] for r in rs) * 1e3,
            decision_us=statistics.median(r['decision_seconds'] for r in rs) * 1e6,
            pruning_pct=100 * statistics.fmean(r['row_groups_skipped'] for r in rs) / max(total, 1),
            index_bytes=rs[0]['index_bytes'], reader_pool_bytes=rs[-1]['reader_pool_bytes'],
            paths=';'.join(f'{k}={n}' for k, n in sorted(paths.items()))))
    ref = {(s['dataset'], s['scenario'], s['variant']): s['p50_ms'] for s in summary}
    for s in summary:
        s['speedup_vs_duckdb_session'] = ref[(s['dataset'], s['scenario'], 'duckdb_session')] / s['p50_ms']
        s['speedup_vs_phase3_original'] = ref[(s['dataset'], s['scenario'], 'phase3_original')] / s['p50_ms']
    summary.sort(key=lambda s: (s['file_bytes'], s['scenario'], s['p50_ms']))
    save('summary.csv', summary)
    io = capture_io()
    (root / 'manifest.json').write_text(json.dumps(dict(
        repeats=args.repeats, budget=args.budget, seconds=perf_counter() - started,
        checked_queries=len(rows), all_correct=True, inputs=inputs,
        python=sys.version.split()[0], platform=platform.platform(), machine=platform.machine(),
        pyarrow=pa.__version__, duckdb=duckdb.__version__,
        process_peak_rss_bytes=io.peak_rss_bytes,
        bypass_policy=BypassPolicy().__dict__,
        memory_scope='index_bytes/reader_pool_bytes are the charged CertSkip structures; '
                     'process_peak_rss_bytes is the whole benchmark process lifetime peak.',
        cache_condition='OS page cache warm (files read repeatedly); not a cold-storage measurement.'),
        indent=2, default=str))
    print('DONE', len(rows), 'checked queries', f'{perf_counter() - started:.0f}s', flush=True)


if __name__ == '__main__':
    main()
