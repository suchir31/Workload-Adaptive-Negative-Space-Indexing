"""Correlated TPC-H lineitem benchmark: certificates off / on / native DuckDB.

Data: DuckDB tpch extension, dbgen(sf). lineitem is written with pyarrow in row
groups of 50,000 rows (as the NYC study). Adaptations, applied identically to every
variant including DuckDB: the three date columns are stored as INT32 days since
1970-01-01 (the predicate language supports integers, not DATE), and DECIMAL
columns as DOUBLE. Two layouts:
  shipdate - sorted by l_shipdate (as requested);
  natural  - dbgen order (l_orderkey, l_linenumber).

TPC-H generation rules give receiptdate - shipdate in [1, 30] and
commitdate - shipdate in [-91, 89]. Evaluation queries are conjunctive ranges on
(shipdate, commitdate, receiptdate). "Empty" families lie outside those bands, so
they are jointly empty but can pass per-column min/max; "match" queries return rows.
Training boxes are wider; every evaluation box is a distinct sub-box of a training box.

Variants (interleaved, seeded shuffle per repetition):
  certs_off      execute_fast, empty index (native min/max pruning only)
  certs_on       execute_fast, trained Phase 3 index
  certs_on_bypass the same with the default cost-aware DuckDB bypass (end-to-end)
  duckdb         native DuckDB on a reused connection and view
Every result is checked against DuckDB as a row multiset.
"""
import argparse
import csv
import json
import random
import statistics
import sys
from pathlib import Path
from time import perf_counter

import duckdb
import pyarrow.parquet as pq

from certskip.engine import Workload
from certskip.experiments import _rows
from certskip.phase3 import BypassPolicy, NativeIndexWrapper, ReaderPool, execute_fast, pack_phase3, prepare_phase3
from certskip.predicates import Interval as I, Region as R

sys.path.insert(0, str(Path(__file__).parent))
from manifest_util import write_manifest  # noqa: E402

EPOCH_SQL = "DATE '1970-01-01'"


def generate(sf, out_dir, row_group=50_000):
    out_dir.mkdir(parents=True, exist_ok=True)
    paths = {k: out_dir / f'lineitem_sf{sf:g}_{k}.parquet' for k in ('shipdate', 'natural')}
    if all(p.exists() for p in paths.values()):
        return paths
    c = duckdb.connect()
    c.execute('INSTALL tpch')
    c.execute('LOAD tpch')
    c.execute(f'CALL dbgen(sf={sf})')
    cols = []
    for name, typ in c.execute("SELECT column_name, data_type FROM information_schema.columns "
                               "WHERE table_name='lineitem' ORDER BY ordinal_position").fetchall():
        if typ == 'DATE':
            cols.append(f'CAST({name} - {EPOCH_SQL} AS INTEGER) AS {name}')
        elif typ.startswith('DECIMAL'):
            cols.append(f'CAST({name} AS DOUBLE) AS {name}')
        else:
            cols.append(name)
    sel = 'SELECT ' + ', '.join(cols) + ' FROM lineitem'
    for layout, order in (('shipdate', 'l_shipdate, l_orderkey, l_linenumber'),
                          ('natural', 'l_orderkey, l_linenumber')):
        t = c.execute(f'{sel} ORDER BY {order}').fetch_arrow_table()
        tmp = paths[layout].with_suffix('.tmp')
        pq.write_table(t, tmp, row_group_size=row_group)
        tmp.rename(paths[layout])
        del t
    c.close()
    return paths


def day_range(path):
    c = duckdb.connect()
    lo, hi = c.execute(f"SELECT min(l_shipdate), max(l_shipdate) FROM read_parquet('{path}')").fetchone()
    c.close()
    return lo, hi


def workloads(lo, hi, seed, n_train=48, n_eval=100):
    """Training boxes and disjoint evaluation sub-boxes.

    Families (S=shipdate, C=commitdate, R=receiptdate):
      late_receipt : S in [D, D+w], R in [D+w+31+g, ...]    (R - S <= 30: empty)
      early_receipt: S in [D, D+w], R in [D-k, D]            (R - S >= 1: empty)
      late_commit  : S in [D, D+w], C in [D+w+90+g, ...]    (C - S <= 89: empty)
      match        : S in [D, D+w], R in [D+5, D+w+20]       (returns rows)
    """
    rng = random.Random(seed)
    fams = ['late_receipt', 'early_receipt', 'late_commit', 'match']

    def box(fam, d, w, k, g):
        if fam == 'late_receipt':
            return R.of(l_shipdate=I(d, d + w), l_receiptdate=I(d + w + 31 + g, d + w + 31 + g + k))
        if fam == 'early_receipt':
            return R.of(l_shipdate=I(d, d + w), l_receiptdate=I(d - k, d - g))
        if fam == 'late_commit':
            return R.of(l_shipdate=I(d, d + w), l_commitdate=I(d + w + 90 + g, d + w + 90 + g + k))
        return R.of(l_shipdate=I(d, d + w), l_receiptdate=I(d + 5, d + w + 20))

    train, meta = [], []
    for i in range(n_train):
        fam = fams[i % 4]
        d = rng.randint(lo + 130, hi - 200)
        train.append((fam, d, box(fam, d, 60, 60, 0)))
    evals = []
    seen = {t[2] for t in train}
    while len(evals) < n_eval:
        fam, d, _ = train[rng.randrange(len(train))]
        # sub-box of the training box: shift start inside, shrink widths
        dd = d + rng.randint(0, 20)
        w = rng.randint(5, 60 - (dd - d))
        if fam in ('late_receipt', 'late_commit'):
            # keep the receipt/commit window inside the training window [d+60+31, d+151] etc.
            off = 31 if fam == 'late_receipt' else 90
            col = 'l_receiptdate' if fam == 'late_receipt' else 'l_commitdate'
            t_lo, t_hi = d + 60 + off, d + 60 + off + 60
            s = rng.randint(max(t_lo, dd + w + off), t_hi - 5)
            e = rng.randint(s, t_hi)
            q = R.of(l_shipdate=I(dd, dd + w), **{col: I(s, e)})
        elif fam == 'early_receipt':
            t_lo, t_hi = d - 60, d
            e = rng.randint(t_lo + 5, min(t_hi, dd))
            s = rng.randint(t_lo, e)
            q = R.of(l_shipdate=I(dd, dd + w), l_receiptdate=I(s, e))
        else:
            q = R.of(l_shipdate=I(dd, dd + w), l_receiptdate=I(dd + 5, dd + w + 20))
        if q in seen:
            continue
        seen.add(q)
        evals.append((fam, q))
    w = Workload()
    for _, _, q in train:
        w.observe(q, 1)
    return w, train, evals


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument('--output', required=True, type=Path)
    p.add_argument('--sf', type=float, default=1)
    p.add_argument('--data-dir', type=Path, default=Path('data/tpch'))
    p.add_argument('--repeats', type=int, default=5)
    p.add_argument('--budget', type=int, default=98304)
    p.add_argument('--seed', type=int, default=20261213)
    a = p.parse_args()
    root = a.output.resolve()
    root.mkdir(parents=True, exist_ok=False)
    t0 = perf_counter()
    paths = generate(a.sf, a.data_dir)
    gen_s = perf_counter() - t0
    rows, builds, inputs = [], [], {}
    for layout, path in paths.items():
        path = path.resolve()
        md = pq.ParquetFile(path).metadata
        lo, hi = day_range(path)
        w, train, evals = workloads(lo, hi, a.seed)
        queries = [q for _, q in evals]
        fam_of = {q: f for f, q in evals}
        # Build: 5 timed builds; the last index is used.
        for b in range(a.repeats):
            s0 = perf_counter()
            grouped, gb, *_ = prepare_phase3([str(path)], w, candidate_limit=1000, candidate_strategy='queries')
            index, _ = pack_phase3(grouped, gb, a.budget, native_lookup=True, compiled_selection=True)
            builds.append(dict(layout=layout, build=b, seconds=perf_counter() - s0, proofs=len(index),
                               index_bytes=index.memory_bytes, budget=a.budget))
        inputs[layout] = dict(path=str(path), rows=md.num_rows, row_groups=md.num_row_groups,
                              shipdate_days=[lo, hi], training=[(f, q.to_dict()) for f, _, q in train],
                              evaluation=[(f, q.to_dict()) for f, q in evals])
        truth_conn = duckdb.connect()
        truth_conn.read_parquet([str(path)]).create_view('certskip_input')
        truth = {q: _rows(truth_conn.execute('SELECT * FROM certskip_input WHERE ' + q.sql()).fetch_arrow_table())
                 for q in queries}
        truth_conn.close()
        session = duckdb.connect()
        session.read_parquet([str(path)]).create_view('certskip_input')
        bypass_conn = duckdb.connect()
        pool = ReaderPool(max_bytes=4 << 20)
        empty = NativeIndexWrapper()
        policy = BypassPolicy()

        def run(v, q):
            if v == 'duckdb':
                return session.execute('SELECT * FROM certskip_input WHERE ' + q.sql()).fetch_arrow_table(), None
            if v == 'certs_off':
                r = execute_fast([path], q, empty, reader_pool=pool)
            elif v == 'certs_on':
                r = execute_fast([path], q, index, reader_pool=pool)
            else:
                r = execute_fast([path], q, index, reader_pool=pool, bypass=policy, connection=bypass_conn)
            return r.table, r.stats

        variants = ['certs_off', 'certs_on', 'certs_on_bypass', 'duckdb']
        for v in variants:
            run(v, queries[0])  # warm-up
        for rep in range(1, a.repeats + 1):
            order = variants[:]
            random.Random(a.seed + rep + (0 if layout == 'shipdate' else 1000)).shuffle(order)
            for v in order:
                for qi, q in enumerate(queries):
                    s0 = perf_counter()
                    table, st = run(v, q)
                    wall = perf_counter() - s0
                    assert _rows(table) == truth[q], (layout, v, qi)
                    rows.append(dict(layout=layout, variant=v, repetition=rep, query_id=qi, family=fam_of[q],
                                     wall_seconds=wall, result_rows=table.num_rows,
                                     row_groups=md.num_row_groups,
                                     row_groups_read=st.row_groups_read if st else None,
                                     stats_skips=st.row_groups_skipped_by_statistics if st else None,
                                     cert_skips=getattr(st, 'planned_certificate_skips', None) if st else None,
                                     bytes_read=st.estimated_bytes_read if st else None,
                                     bytes_skipped=st.estimated_bytes_skipped if st else None,
                                     execution_path=getattr(st, 'execution_path', 'duckdb') if st else 'duckdb'))
        session.close()
        bypass_conn.close()
        print('done', layout, f'{perf_counter() - t0:.0f}s', flush=True)

    def save(name, data):
        with (root / name).open('w', newline='') as f:
            wr = csv.DictWriter(f, fieldnames=list(data[0]))
            wr.writeheader()
            wr.writerows(data)
    save('queries.csv', rows)
    save('builds.csv', builds)
    summary = []
    for layout in paths:
        bsec = statistics.median(b['seconds'] for b in builds if b['layout'] == layout)
        ib = [b for b in builds if b['layout'] == layout][-1]
        per = {}
        for fam in ('all', 'late_receipt', 'early_receipt', 'late_commit', 'match'):
            for v in ('certs_off', 'certs_on', 'certs_on_bypass', 'duckdb'):
                rs = [r for r in rows if r['layout'] == layout and r['variant'] == v and
                      (fam == 'all' or r['family'] == fam)]
                walls = sorted(r['wall_seconds'] for r in rs)
                n = rs[0]['row_groups']
                rec = dict(layout=layout, family=fam, variant=v, samples=len(rs),
                           p50_ms=statistics.median(walls) * 1e3,
                           p95_ms=walls[min(len(walls) - 1, int(round(0.95 * (len(walls) - 1))))] * 1e3,
                           mean_ms=statistics.fmean(walls) * 1e3)
                if v != 'duckdb':
                    rec.update(skipped_pct=100 * statistics.fmean(n - r['row_groups_read'] for r in rs) / n,
                               stats_skipped_pct=100 * statistics.fmean(r['stats_skips'] for r in rs) / n,
                               cert_skipped_pct=100 * statistics.fmean(r['cert_skips'] for r in rs) / n,
                               mean_groups_read=statistics.fmean(r['row_groups_read'] for r in rs),
                               mean_mb_read=statistics.fmean(r['bytes_read'] for r in rs) / 1e6,
                               paths=';'.join(sorted({r['execution_path'] for r in rs})))
                per[(fam, v)] = rec
                summary.append(rec)
        on, off, dk = per[('all', 'certs_on')], per[('all', 'certs_off')], per[('all', 'duckdb')]
        for rec in summary:
            if rec['layout'] == layout and rec['family'] == 'all':
                rec['build_seconds_median'] = bsec
                rec['index_bytes'] = ib['index_bytes'] if rec['variant'].startswith('certs_on') else 0
                rec['proofs'] = ib['proofs'] if rec['variant'].startswith('certs_on') else 0
        for rec in (on, per[('all', 'certs_on_bypass')]):
            for ref, key in ((off, 'break_even_vs_certs_off'), (dk, 'break_even_vs_duckdb')):
                gain = (ref['mean_ms'] - rec['mean_ms']) / 1e3
                rec[key] = round(bsec / gain, 1) if gain > 0 else 'never'
    keys = sorted({k for s in summary for k in s}, key=lambda k: list(summary[0]).index(k) if k in summary[0] else 99)
    with (root / 'summary.csv').open('w', newline='') as f:
        wr = csv.DictWriter(f, fieldnames=keys)
        wr.writeheader()
        wr.writerows(summary)
    write_manifest(root, inputs=[Path(v['path']) for v in inputs.values()], sf=a.sf, repeats=a.repeats,
                   budget=a.budget, seed=a.seed, generation_seconds=gen_s, seconds=perf_counter() - t0,
                   checked_queries=len(rows), all_correct=True, datasets=inputs,
                   adaptations='DATE columns stored as INT32 days since 1970-01-01; DECIMAL as DOUBLE; '
                               'row groups of 50,000 rows written by pyarrow (default snappy)')
    print(json.dumps([{k: (round(v, 3) if isinstance(v, float) else v) for k, v in s.items()}
                      for s in summary if s['family'] == 'all'], indent=1))


if __name__ == '__main__':
    main()
