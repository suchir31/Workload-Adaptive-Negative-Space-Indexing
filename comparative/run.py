"""Comparative evaluation of CertSkip against lightweight competing data-skipping indexes.

Track 1 (index-only): every index only chooses the surviving row groups; all of them
then use the same native executor (Reader.execute_selected: predicate-first, sparse,
batched). Automatic bypass is off. Adaptive CertSkip runs as Phase3CertSkip with
bypass=False, whose execute_fast path calls the same executor.
Track 2 (end-to-end): native DuckDB (persistent connection), static CertSkip through
execute_fast with bypass on a borrowed connection, and Phase3CertSkip with all defaults.

Every result is compared with DuckDB as a row multiset; every skipped row group of the
index-only variants is checked against exact per-group ground truth computed in numpy.
Variant order is shuffled per query with a deterministic seed. Training and evaluation
queries are disjoint; grid/Bloom parameters are chosen from data + training queries.

Run from the repository root:  .venv/bin/python -m comparative.run --output <new dir>
"""
import argparse
import csv
import json
from pathlib import Path
import platform
import random
import sys
from time import perf_counter
import traceback

import duckdb
import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq

from certskip import Interval as I, Region as R, Workload
from certskip.experiments import _rows
from certskip.phase3 import (BypassPolicy, Phase3CertSkip, ReaderPool, execute_fast,
                             pack_phase3, prepare_phase3)
from comparative.baselines import (BloomIndex, GridIndex, independent_certificate_workload,
                                   load_columns, matching_groups, tune_grid)
from examples.adaptive_packing_rerun import BASE, digest, read
from examples.optimization_study import expected
from examples.phase3_scalability import scale_workload
from examples.selection_experiments import narrowed, templates

KIB = 1024
BUDGETS = [16, 32, 64, 96, 128, 256]
PRIMARY = 96
SESSION = dict(epoch_size=20, window_size=40)     # existing adaptive configuration
TRACK1 = ('minmax', 'bloom', 'grid', 'cert_independent', 'cert_static', 'cert_adaptive')
TRACK2 = ('duckdb', 'cert_static_e2e', 'cert_adaptive_e2e')


def wl(queries, weight=1):
    w = Workload()
    for q in queries:
        w.observe(q, weight)
    return w


# ------------------------------------------------------------------------ workloads

def synthetic_workloads():
    """(name, dataset, training Workload, evaluation queries, grid/bloom dims)."""
    out = []
    for name, data, scen in (('high_overlap', 'correlated', 'high_overlap'),
                             ('low_overlap', 'correlated', 'low_overlap'),
                             ('independent_random', 'independent', 'random')):
        base = templates(scen)
        tr, ev = random.Random(72), random.Random(73)       # existing selector protocol
        train = [tr.choice(base) for _ in range(240)]
        evq = [narrowed(ev.choice(base)) for _ in range(100)]
        assert not set(train) & set(evq)
        out.append((name, data, wl(train), evq))
    # Composite equality: training sees 3x3 boxes; evaluation asks single points inside.
    rng = random.Random(74)
    centers = [((10 + 8 * c + d) + 1, (60 + 8 * c + d) + 1) for c in range(4) for d in range(3)]
    boxes = [R.of(x=I(a - 1, a + 1), y=I(b - 1, b + 1)) for a, b in centers]
    train = [rng.choice(boxes) for _ in range(240)]
    evq = []
    for _ in range(100):
        a, b = rng.choice(centers)
        evq.append(R.of(x=I.eq(a + rng.randint(-1, 1)), y=I.eq(b + rng.randint(-1, 1))))
    out.append(('equality', 'correlated', wl(train), evq))
    # Multi-column ranges with varying selectivity (widths 2..24), off-diagonal.
    rng = random.Random(75)
    base = []
    for i, w in enumerate((2, 6, 12, 24)):
        for j in range(4):
            x0 = 5 + 20 * j
            y0 = (x0 + 30 + 7 * i) % (100 - w)
            base.append(R.of(x=I(x0, x0 + w), y=I(y0, y0 + w)))
    train = [rng.choice(base) for _ in range(240)]
    evq = [narrowed(rng.choice(base)) for _ in range(100)]
    assert not set(train) & set(evq)
    out.append(('multi_range', 'correlated', wl(train), evq))
    return out


def nyc_workloads(path):
    con = duckdb.connect()
    con.read_parquet(str(path)).create_view('t')
    rare = con.execute('''SELECT PULocationID, DOLocationID, count(*) c FROM t
        WHERE PULocationID BETWEEN 1 AND 263 AND DOLocationID BETWEEN 1 AND 263
        GROUP BY 1,2 HAVING c BETWEEN 5 AND 50 ORDER BY 1,2 LIMIT 8''').fetchall()
    frequent = con.execute('''SELECT PULocationID, DOLocationID, count(*) c FROM t
        WHERE PULocationID BETWEEN 1 AND 263 AND DOLocationID BETWEEN 1 AND 263
        GROUP BY 1,2 ORDER BY c DESC,1,2 LIMIT 8''').fetchall()
    con.close()
    # Same construction as examples.phase3_scalability.real_nyc_workload / final_nyc_taxi.
    train = wl([R.of(PULocationID=I.eq(p), DOLocationID=I.eq(d)) for p, d, _ in rare], 20)
    ev = lambda rs: [R.of(PULocationID=I.eq(p), DOLocationID=I.eq(d), VendorID=I.eq(2)) for p, d, _ in rs]
    rng = random.Random(71)
    hi, zero = ev(rare), ev(frequent)
    rtrain = wl([R.of(PULocationID=I(p - 2, p + 2), DOLocationID=I(d - 2, d + 2)) for p, d, _ in rare], 20)
    rev = [R.of(PULocationID=I(p - 1, p + 1), DOLocationID=I(d - 1, d + 1), VendorID=I.eq(2)) for p, d, _ in rare]
    return [('nyc_rare', 'nyc', train, [rng.choice(hi) for _ in range(100)]),
            ('nyc_frequent', 'nyc', train, [rng.choice(zero) for _ in range(100)]),
            ('nyc_mixed', 'nyc', train, [rng.choice(hi if i % 2 == 0 else zero) for i in range(100)]),
            ('nyc_range', 'nyc', rtrain, [rng.choice(rev) for _ in range(100)])], dict(rare=rare, frequent=frequent)


def dims_of(training):
    seen = []
    for q, _ in training.snapshot():
        for n, _ in q.terms:
            if n not in seen:
                seen.append(n)
    return tuple(seen)


# ------------------------------------------------------------------------- builders

class Built:
    """All indexes for one (dataset, training workload, budget)."""

    def __init__(self, path, cols, offsets, training, budget, prepared, indep_prepared, log):
        self.path, self.budget, self.training = path, budget, training
        dims = dims_of(training)
        self.builds = []
        g, tune_s, trials = tune_grid(cols, offsets, dims, budget, training)
        self.grid = g
        self.builds.append(dict(variant='grid', build_s=g.build_seconds if g else 0, tune_s=tune_s,
                                index_bytes=g.memory_bytes if g else 0, feasible=g is not None,
                                config=json.dumps(dict(kind=g.kind, cells=[s - 1 for s in g.shape], dims=g.dims)) if g else '',
                                trials=json.dumps(trials)))
        b = BloomIndex.build(cols, offsets, dims, budget)
        self.bloom = b
        self.builds.append(dict(variant='bloom', build_s=b.build_seconds if b else 0, tune_s=0,
                                index_bytes=b.memory_bytes if b else 0, feasible=b is not None,
                                config=json.dumps(dict(dims=b.dims, k_mean=float(b.hashes.mean()),
                                                       bits_per_key=float(b.sizes.sum() / max(1, b.distinct.sum())),
                                                       fpr=b.measured_fpr)) if b else '', trials=''))
        for name, prep in (('cert_static', prepared), ('cert_independent', indep_prepared)):
            if prep is None:
                setattr(self, name, None)
                continue
            grouped, gbytes, prep_s = prep
            t0 = perf_counter()
            try:
                ix, sel = pack_phase3(grouped, gbytes, budget)
                ok = ix.memory_bytes <= budget
            except ValueError:
                ix, sel, ok = None, [], False
            pack_s = perf_counter() - t0
            setattr(self, name, ix if ok else None)
            self.builds.append(dict(variant=name, build_s=prep_s + pack_s, tune_s=pack_s,
                                    index_bytes=ix.memory_bytes if ix else 0, feasible=ok,
                                    config=json.dumps(dict(entries=len(sel), verify_s=prep_s, select_pack_s=pack_s)),
                                    trials=''))
        for b in self.builds:
            assert b['index_bytes'] <= budget, b
            log(f"  {b['variant']}: {b['index_bytes']} B feasible={b['feasible']} build={b['build_s']:.3f}s")

    def session(self, e2e):
        opts = dict(memory_budget=self.budget, **SESSION)
        if not e2e:
            opts.update(bypass=False)
        t0 = perf_counter()
        s = Phase3CertSkip([self.path], **opts)
        s.train(self.training)
        return s, perf_counter() - t0


def prepare(path, training, strategy, limit=1000):
    t0 = perf_counter()
    grouped, gbytes, *_ = prepare_phase3([str(path)], training, limit, strategy)
    return grouped, gbytes, perf_counter() - t0


# --------------------------------------------------------------------------- runner

def run_stream(tag, path, cols, offsets, built, stream, reps, truth, pool, rows, variants, phases=None,
               adaptive_grid=False):
    qd_cache = {}
    true_groups = {q: matching_groups(cols, offsets, q) for q in set(stream)}
    duck = duckdb.connect()
    duck.read_parquet(str(path)).create_view('certskip_input')
    bypass_conn = duckdb.connect()
    policy = BypassPolicy()
    for rep in range(1, reps + 1):
        sessions = {}
        for v, e2e in (('cert_adaptive', False), ('cert_adaptive_e2e', True)):
            if v in variants:
                try:
                    s, t = built.session(e2e)
                    sessions[v] = s
                    rows.append(dict(**tag, rep=rep, variant=v, query=0, kind='build', wall_s=t, refresh_s=t,
                                     charged_bytes=s.resident_bytes, index_bytes=s.index.memory_bytes))
                except ValueError as e:
                    rows.append(dict(**tag, rep=rep, variant=v, query=0, kind='infeasible', error=str(e)))
        agrid = built.grid
        window = []
        for qi, q in enumerate(stream, 1):
            qd = qd_cache.setdefault(q, q.to_dict())
            order = [v for v in variants if (v not in ('cert_adaptive', 'cert_adaptive_e2e') or v in sessions)]
            random.Random(rep * 100003 + qi).shuffle(order)
            for v in order:
                rec = dict(**tag, rep=rep, variant=v, query=qi, kind='query',
                           phase=(phases[qi - 1] if phases else ''))
                index = {'grid': built.grid, 'bloom': built.bloom, 'cert_static': built.cert_static,
                         'cert_independent': built.cert_independent, 'adaptive_grid': agrid}.get(v, 'n/a')
                if index is None or (v == 'cert_static_e2e' and built.cert_static is None):
                    continue  # infeasible at this budget (recorded in builds)
                refresh = 0.0
                t0 = perf_counter()
                if v == 'duckdb':
                    table = duck.execute('SELECT * FROM certskip_input WHERE ' + q.sql()).fetch_arrow_table()
                    lookup = 0.0
                    skipped = stats_sk = None
                    path_name = 'duckdb'
                elif v in sessions:
                    s = sessions[v]
                    n = s.refresh_count
                    res = s.execute(q)
                    table, st = res.table, res.stats
                    if s.refresh_count != n:
                        refresh = s.last_build.total_seconds
                    lookup = st.pruning_seconds
                    path_name = getattr(st, 'execution_path', '')
                    rec['path_reason'] = getattr(st, 'path_reason', '')
                    stats_sk = st.row_groups_skipped_by_statistics
                    skipped = None
                elif v == 'cert_static_e2e':
                    res = execute_fast([path], q, built.cert_static, reader_pool=pool, bypass=policy,
                                       connection=bypass_conn)
                    table, st = res.table, res.stats
                    lookup, path_name = st.pruning_seconds, st.execution_path
                    rec['path_reason'] = st.path_reason
                    stats_sk, skipped = st.row_groups_skipped_by_statistics, None
                else:
                    with pool.acquire([str(path)]) as snaps:
                        p, ver, r = snaps[0]
                        l0 = perf_counter()
                        native = built.cert_static if v == 'cert_static' else built.cert_independent if v == 'cert_independent' else None
                        surv, st = r.plan_indexed(p, ver, qd, native._native_idx if native is not None else None)
                        stats_sk = st.row_groups_skipped_by_statistics
                        surv = list(surv)
                        if v in ('grid', 'adaptive_grid'):
                            m = index.may_contain(q)
                            surv = [g for g in surv if m[g]]
                        elif v == 'bloom':
                            m, kind = index.may_contain(q)
                            rec['support'] = kind
                            surv = [g for g in surv if m[g]]
                        lookup = perf_counter() - l0
                        table, _ = r.execute_selected(surv, qd, True, True, True, True)
                        groups = r.num_row_groups()
                        skipped = sorted(set(range(groups)) - set(surv))
                        gb = r.group_compressed_bytes()
                    path_name = 'native_selected'
                wall = perf_counter() - t0
                correct = _rows(table) == truth[q]
                rec.update(wall_s=wall, lookup_s=lookup, refresh_s=refresh, exec_path=path_name, correct=correct)
                if v in sessions or v == 'cert_static_e2e':
                    st = res.stats
                    rec.update(groups=st.row_groups_read + st.row_groups_skipped, skipped=st.row_groups_skipped,
                               stats_skipped=stats_sk, bytes_avoided=st.estimated_bytes_skipped)
                    if v in sessions:
                        rec['charged_bytes'] = sessions[v].resident_bytes
                        rec['index_bytes'] = sessions[v].index.memory_bytes
                        # Never silent: a charged-state overrun is recorded, counted and reported.
                        rec['budget_violation'] = rec['charged_bytes'] > built.budget
                        # Re-plan with the index that served this query to audit every skip.
                        if not sessions[v].is_bypassed and path_name != 'duckdb':
                            with pool.acquire([str(path)]) as snaps:
                                p, ver, r = snaps[0]
                                surv, _ = r.plan_indexed(p, ver, qd, sessions[v].index._native_idx)
                            rec['wrong_skips'] = len((set(range(r.num_row_groups())) - set(surv)) & true_groups[q])
                elif skipped is not None:
                    rec.update(groups=groups, skipped=len(skipped), stats_skipped=stats_sk,
                               bytes_avoided=int(sum(gb[g] for g in skipped)),
                               wrong_skips=len(set(skipped) & true_groups[q]))
                rows.append(rec)
            if adaptive_grid and 'adaptive_grid' in variants:
                window.append(q)
                window = window[-40:]
                if qi % 20 == 0:
                    t0 = perf_counter()
                    g, _, _ = tune_grid(cols, offsets, built.grid.dims if built.grid else dims_of(built.training),
                                        built.budget, wl(window))
                    if g is not None:
                        agrid = g
                    rows.append(dict(**tag, rep=rep, variant='adaptive_grid', query=qi, kind='refresh',
                                     wall_s=perf_counter() - t0, refresh_s=perf_counter() - t0,
                                     index_bytes=agrid.memory_bytes if agrid else 0))
        for s in sessions.values():
            s.close()
    duck.close()
    bypass_conn.close()


def main():
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument('--output', required=True, type=Path)
    ap.add_argument('--repeats', type=int, default=3, help='repetitions at the primary 96 KiB budget')
    ap.add_argument('--sweep-repeats', type=int, default=1, help='repetitions at the other budgets')
    ap.add_argument('--budgets', nargs='+', type=int, default=BUDGETS, help='KiB')
    ap.add_argument('--nyc', default='data/real/nyc_taxi_60rg.parquet')
    ap.add_argument('--scale', nargs='*', default=['100MB', '500MB', '1GB'])
    ap.add_argument('--skip', nargs='*', default=[], help='stages to skip: main shift scale')
    ap.add_argument('--workloads', nargs='*', default=None, help='restrict the main stage (smoke runs)')
    args = ap.parse_args()
    out = args.output
    if out.exists() and any(out.iterdir()):
        ap.error('Output exists; choose a new directory (prior artifacts are preserved)')
    out.mkdir(parents=True, exist_ok=True)
    logf = (out / 'run.log').open('a')

    def log(msg):
        print(msg, flush=True)
        logf.write(msg + '\n')
        logf.flush()

    started = perf_counter()
    hashes = {(int(r['rows']), int(r['seed']), r['mode']): r['data_sha256'] for r in read(BASE / 'candidate_pools.csv')}
    data = {}
    for mode in ('correlated', 'independent'):
        p = Path(f'results/optimization-study/{mode}-1000000-71.parquet').resolve()
        assert digest(p) == hashes[1000000, 71, mode], 'Historical dataset changed'
        data[mode] = p
    nyc = Path(args.nyc).resolve()
    workloads = synthetic_workloads()
    nyc_meta = {}
    if nyc.exists():
        nw, nyc_meta = nyc_workloads(nyc)
        workloads += nw
        data['nyc'] = nyc
    rows, builds = [], []
    pool = ReaderPool(max_bytes=1 << 20)
    colcache, prepcache = {}, {}

    def columns(ds, needed):
        key = (ds, tuple(sorted(needed)))
        if key not in colcache:
            colcache[key] = load_columns(data[ds], sorted(needed))
        return colcache[key]

    def save():
        for name, rs in (('queries.csv', rows), ('builds.csv', builds)):
            keys = sorted({k for r in rs for k in r})
            with (out / name).open('w', newline='') as f:
                w = csv.DictWriter(f, fieldnames=keys)
                w.writeheader()
                w.writerows(rs)

    def build_for(name, ds, training, budget, queries, independent=True):
        needed = set(dims_of(training)) | {n for q in queries for n, _ in q.terms}
        cols, offsets = columns(ds, needed)
        if (name, ds) not in prepcache:
            prepcache[name, ds] = prepare(data[ds], training, 'refined')
        ikey = ('independent', ds, dims_of(training))
        if independent and ikey not in prepcache:
            prepcache[ikey] = prepare(data[ds], independent_certificate_workload(cols, dims_of(training)),
                                      'queries', limit=10**6)
        st, ind = prepcache[name, ds], prepcache.get(ikey) if independent else None
        built = Built(str(data[ds]), cols, offsets, training, budget, st, ind, log)
        return built, cols, offsets

    # ---------------------------------------------------------------- main + sweep
    if 'main' not in args.skip:
        for name, ds, training, evq in workloads:
            if args.workloads is not None and name not in args.workloads:
                continue
            truth = expected(data[ds], list(dict.fromkeys(evq)))
            for kib in args.budgets:
                budget = kib * KIB
                log(f'[{perf_counter() - started:7.1f}s] {name} @ {kib} KiB')
                built, cols, offsets = build_for(name, ds, training, budget, evq)
                tag = dict(stage='main', workload=name, dataset=ds, budget_kib=kib)
                for b in built.builds:
                    builds.append(dict(**tag, **b))
                variants = TRACK1 + TRACK2
                reps = args.repeats if kib == PRIMARY else args.sweep_repeats
                run_stream(tag, built.path, cols, offsets, built, evq, reps, truth, pool, rows, variants)
            save()

    # ----------------------------------------------------------------- shift (F)
    if 'shift' not in args.skip:
        hi = [w for w in workloads if w[0] == 'high_overlap'][0]
        lo = [w for w in workloads if w[0] == 'low_overlap'][0]
        # 200 + 200: the existing 400-query structure; evaluation queries cycle deterministically.
        rng = random.Random(76)
        stream = [rng.choice(hi[3]) for _ in range(200)] + [rng.choice(lo[3]) for _ in range(200)]
        phases = ['pre'] * 200 + ['post'] * 200
        truth = expected(data['correlated'], list(dict.fromkeys(stream)))
        for kib in (32, 96, 256):
            if kib not in args.budgets:
                continue
            log(f'[{perf_counter() - started:7.1f}s] shift @ {kib} KiB')
            built, cols, offsets = build_for('high_overlap', 'correlated', hi[2], kib * KIB, stream)
            tag = dict(stage='shift', workload='shift_high_to_low', dataset='correlated', budget_kib=kib)
            for b in built.builds:
                builds.append(dict(**tag, **b))
            run_stream(tag, built.path, cols, offsets, built, stream, args.repeats if kib == PRIMARY else 1,
                       truth, pool, rows, TRACK1 + ('adaptive_grid',) + TRACK2, phases, adaptive_grid=True)
            save()

    # ------------------------------------------------------------- scalability
    if 'scale' not in args.skip:
        training, evq = scale_workload()
        for size in args.scale:
            p = Path(f'data/phase3-scale-final/synth_{size}.parquet')
            if not p.exists():
                log(f'skip scale {size}: missing input')
                continue
            data[f'synth_{size}'] = p.resolve()
            log(f'[{perf_counter() - started:7.1f}s] scale {size} @ {PRIMARY} KiB')
            truth = expected(p.resolve(), list(dict.fromkeys(evq)))
            stream = evq * 5
            built, cols, offsets = build_for('scale', f'synth_{size}', training, PRIMARY * KIB, stream,
                                             independent=False)
            tag = dict(stage='scale', workload=f'scale_{size}', dataset=f'synth_{size}', budget_kib=PRIMARY)
            for b in built.builds:
                builds.append(dict(**tag, **b))
            run_stream(tag, built.path, cols, offsets, built, stream, 1, truth, pool, rows,
                       ('minmax', 'grid', 'bloom', 'cert_static', 'duckdb', 'cert_static_e2e'))
            colcache.clear()
            save()

    save()
    q = [r for r in rows if r.get('kind') == 'query']
    manifest = dict(
        seconds=round(perf_counter() - started, 1), timed_queries=len(q),
        mismatches=sum(1 for r in q if not r['correct']),
        wrong_skips=sum(int(r.get('wrong_skips') or 0) for r in q),
        budget_violations=sum(1 for b in builds if b['index_bytes'] > b['budget_kib'] * KIB)
        + sum(1 for r in q if r.get('budget_violation')),
        budget_violation_detail=[dict(workload=r['workload'], budget_kib=r['budget_kib'], variant=r['variant'],
                                      rep=r['rep'], query=r['query'], charged=r['charged_bytes'])
                                 for r in q if r.get('budget_violation')],
        datasets={k: dict(path=str(v), bytes=v.stat().st_size, row_groups=pq.ParquetFile(v).num_row_groups,
                          sha256=digest(v) if v.stat().st_size < (1 << 28) else 'not hashed (large)')
                  for k, v in data.items()},
        workloads={n: dict(dataset=ds, training=[(qq.to_dict(), f) for qq, f in tr.snapshot()],
                           evaluation=[qq.to_dict() for qq in ev]) for n, ds, tr, ev in workloads},
        nyc_routes=nyc_meta, budgets_kib=args.budgets, primary_kib=PRIMARY, repeats=args.repeats,
        sweep_repeats=args.sweep_repeats, adaptive_config=SESSION, candidate_strategy='refined (Phase3 default)',
        python=sys.version.split()[0], platform=platform.platform(), machine=platform.machine(),
        pyarrow=pa.__version__, duckdb=duckdb.__version__, numpy=np.__version__)
    (out / 'manifest.json').write_text(json.dumps(manifest, indent=1, default=str) + '\n')
    log(f"DONE {manifest['timed_queries']} queries, mismatches={manifest['mismatches']}, "
        f"wrong_skips={manifest['wrong_skips']}, budget_violations={manifest['budget_violations']}, "
        f"{manifest['seconds']} s")


if __name__ == '__main__':
    main()
