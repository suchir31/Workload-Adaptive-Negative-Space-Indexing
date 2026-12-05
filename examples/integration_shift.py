"""End-to-end workload-shift comparison: previous adaptive session vs final integrated one.

Reuses the hash-checked adaptive-rerun inputs (1M rows, 100 row groups, 400 queries,
shift at query 200, epoch 20, window 40) and adds one large-file case (synth 500 MB,
50 row groups) where the 256 MiB bypass threshold applies; its shift mirrors the eight
evaluation boxes across the diagonal, so the pre-shift index covers none of them.

Variants, run interleaved in seeded shuffled order on every query:
  previous_fresh     OptimizedCertSkip (default cache_lookup), fresh DuckDB per query
                     (the configuration behind the final REPORT.md headline numbers)
  previous_reused    the same with reuse_connection=True
  integrated         Phase3CertSkip defaults: sparse decoding, batched reads, late
                     materialization, cost-aware bypass on one session-owned connection
  integrated_off     Phase3CertSkip with those four switches off (previous native engine)

Every result is checked against DuckDB; charged memory is asserted within budget after
every query. The arguments that actually reach execute_fast are recorded to show the
optimizations are on the online path.
"""
import argparse
import csv
import json
from pathlib import Path
import platform
import random
from statistics import mean
import sys
from time import perf_counter

import duckdb
import pyarrow as pa

from certskip import Interval as I, OptimizedCertSkip, Region as R, Workload
from certskip.experiments import _rows
from certskip import phase3
from certskip.phase3 import Phase3CertSkip
from examples.adaptive_packing_rerun import BASE, DATA, digest, read, sequence
from examples.optimization_study import expected

VARIANTS = ('previous_fresh', 'previous_reused', 'integrated', 'integrated_off')
OFF = dict(late_materialize=False, sparse_decode=False, batched=False, bypass=False)


def scale_sequence(seed=71):
    base, shifted = [], []
    for k in range(8):
        x0, y0 = 40 + k * 90, 540 + ((k * 45) % 360)
        base.append(R.of(x=I(x0 + 2, x0 + 6), y=I(y0 + 2, y0 + 6)))
        shifted.append(R.of(x=I(y0 + 2, y0 + 6), y=I(x0 + 2, x0 + 6)))
    rng = random.Random(seed + 3)
    stream = [rng.choice(base if i < 200 else shifted) for i in range(400)]
    rng = random.Random(seed + 1)
    w = Workload()
    for _ in range(240):
        w.observe(rng.choice(base))
    return w, stream


def make(name, path, budget):
    o = dict(memory_budget=budget, epoch_size=20, window_size=40, candidate_strategy='queries')
    if name == 'previous_fresh':
        return OptimizedCertSkip([path], triggers=False, reuse_connection=False, **o)
    if name == 'previous_reused':
        return OptimizedCertSkip([path], triggers=False, reuse_connection=True, **o)
    return Phase3CertSkip([path], **o, **(OFF if name == 'integrated_off' else {}))


def charged(s):
    if isinstance(s, OptimizedCertSkip):
        return s.resident_bytes + s.RESERVE  # same scope as final_validation.py
    return s.resident_bytes  # Phase3CertSkip.resident_bytes already includes RESERVE


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument('--output', required=True, type=Path)
    p.add_argument('--repeats', type=int, default=3)
    p.add_argument('--large', default='data/phase3-scale-final/synth_500MB.parquet')
    p.add_argument('--large-repeats', type=int, default=1)
    args = p.parse_args()
    hashes = {(int(r['rows']), int(r['seed']), r['mode']): r['data_sha256'] for r in read(BASE / 'candidate_pools.csv')}
    cases = []
    for mode, budget in (('correlated', 98304), ('correlated', 32768), ('independent', 98304)):
        path = (DATA / f'{mode}-1000000-71.parquet').resolve()
        assert digest(path) == hashes[1000000, 71, mode], 'Historical dataset changed'
        cases.append((f'{mode}_1M', path, budget, sequence(71), args.repeats))
    large = Path(args.large)
    if large.exists():
        cases.append(('synth_500MB', large.resolve(), 98304, scale_sequence(), args.large_repeats))

    calls = []
    original = phase3.execute_fast

    def recording(*a, **kw):
        calls.append({k: kw.get(k) for k in ('late_materialize', 'sparse_decode', 'batched')}
                     | dict(bypass=type(kw.get('bypass')).__name__, connection=id(kw.get('connection'))
                            if kw.get('connection') is not None else None))
        return original(*a, **kw)
    phase3.execute_fast = recording

    rows, started = [], perf_counter()
    for case, path, budget, (training, stream), repeats in cases:
        truth = expected(path, stream)
        for rep in range(1, repeats + 1):
            sessions = {v: make(v, path, budget) for v in VARIANTS}
            try:
                for v, s in sessions.items():
                    t0 = perf_counter()
                    s.train(training)
                    rows.append(dict(case=case, budget=budget, rep=rep, variant=v, query=0, wall=perf_counter() - t0,
                                     refresh=perf_counter() - t0, skipped=0, cert=0, path='build', reason='',
                                     charged=charged(s), correct=True))
                for qi, q in enumerate(stream, 1):
                    order = list(VARIANTS)
                    random.Random(1000 * rep + qi).shuffle(order)
                    for v in order:
                        s = sessions[v]
                        n, ncalls = s.refresh_count, len(calls)
                        t0 = perf_counter()
                        r = s.execute(q)
                        wall = perf_counter() - t0
                        assert _rows(r.table) == truth[q], (case, v, qi)
                        c = charged(s)
                        assert c <= budget, (case, v, qi, c, budget)
                        st = r.stats
                        rows.append(dict(case=case, budget=budget, rep=rep, variant=v, query=qi, wall=wall,
                                         refresh=s.last_build.total_seconds if s.refresh_count != n else 0.0,
                                         skipped=st.row_groups_skipped, groups=st.row_groups_read + st.row_groups_skipped,
                                         cert=st.row_groups_skipped_by_certificates,
                                         planned_cert=getattr(st, 'planned_certificate_skips', st.row_groups_skipped_by_certificates),
                                         path=getattr(st, 'execution_path', 'adapter'), reason=getattr(st, 'path_reason', ''),
                                         exec_args=json.dumps(calls[-1]) if len(calls) > ncalls else '',
                                         charged=c, correct=True))
            finally:
                for s in sessions.values():
                    s.close()
            print(case, budget, 'rep', rep, 'done', round(perf_counter() - started, 1), flush=True)
    phase3.execute_fast = original

    args.output.mkdir(parents=True, exist_ok=True)
    keys = sorted({k for r in rows for k in r})
    with (args.output / 'queries.csv').open('w', newline='') as f:
        w = csv.DictWriter(f, fieldnames=keys)
        w.writeheader()
        w.writerows(rows)
    summary = summarize(rows)
    with (args.output / 'summary.csv').open('w', newline='') as f:
        w = csv.DictWriter(f, fieldnames=list(summary[0]))
        w.writeheader()
        w.writerows(summary)
    (args.output / 'manifest.json').write_text(json.dumps(dict(
        cases=[dict(case=c, path=str(pth), sha256=digest(pth) if pth.stat().st_size < 1 << 28 else 'large', budget=b,
                    repeats=rp) for c, pth, b, _, rp in cases],
        checked_queries=sum(1 for r in rows if r['query']), all_correct=True, all_within_budget=True,
        seconds=round(perf_counter() - started, 1), python=sys.version.split()[0], platform=platform.platform(),
        pyarrow=pa.__version__, duckdb=duckdb.__version__,
        memory_scope='Charged = each session\'s own resident_bytes accounting (+RESERVE for OptimizedCertSkip, '
                     'as in final_validation.py); not process RSS. DuckDB connections are outside it.',
        recovery='First post-shift 20-query block whose mean skipped row groups reach 90% of the '
                 'variant\'s pre-shift mean (queries 101-200) and stays there in the next block.'), indent=2) + '\n')
    for r in summary:
        print(r, flush=True)


def summarize(rows):
    out = []
    groups = {}
    for r in rows:
        groups.setdefault((r['case'], r['budget'], r['variant']), []).append(r)
    for (case, budget, v), rs in groups.items():
        reps = sorted({r['rep'] for r in rs})
        per = []
        for rep in reps:
            q = sorted((r for r in rs if r['rep'] == rep and r['query']), key=lambda r: r['query'])
            build = [r for r in rs if r['rep'] == rep and not r['query']][0]
            blocks = [mean(r['skipped'] / r['groups'] for r in q[i:i + 20]) for i in range(0, 400, 20)]
            target = .9 * mean(blocks[5:10])
            # Same rule as analyze_adaptive_rerun.py (1-indexed block i is blocks[i - 1]).
            rec = next((i * 20 - 200 for i in range(11, 20) if blocks[i - 1] >= target and
                        blocks[i] >= target), None) if target else None
            refresh = sum(r['refresh'] for r in q)
            per.append(dict(total=sum(r['wall'] for r in q), refresh=refresh,
                            exec=sum(r['wall'] for r in q) - refresh, initial=build['wall'],
                            post=100 * mean(r['skipped'] / r['groups'] for r in q[200:]),
                            pre=100 * mean(r['skipped'] / r['groups'] for r in q[100:200]),
                            recovery=rec, refreshes=sum(1 for r in q if r['refresh'] > 0),
                            peak=max(r['charged'] for r in rs if r['rep'] == rep),
                            p50=sorted(r['wall'] for r in q if not r['refresh'])[len([r for r in q if not r['refresh']]) // 2],
                            paths={}))
            for r in q:
                key = f"{r['path']}:{r['reason']}" if r['reason'] else r['path']
                per[-1]['paths'][key] = per[-1]['paths'].get(key, 0) + 1
            args = {r['exec_args'] for r in q if r.get('exec_args')}
            per[-1]['exec_args'] = ' | '.join(sorted(args))
        out.append(dict(case=case, budget_bytes=budget, variant=v, repeats=len(per),
                        total_s=mean(x['total'] for x in per), exec_s=mean(x['exec'] for x in per),
                        refresh_s=mean(x['refresh'] for x in per), initial_build_s=mean(x['initial'] for x in per),
                        query_p50_ms=1e3 * mean(x['p50'] for x in per),
                        pre_shift_pruning_pct=mean(x['pre'] for x in per),
                        post_shift_pruning_pct=mean(x['post'] for x in per),
                        recovery_queries=','.join('NA' if x['recovery'] is None else str(x['recovery']) for x in per),
                        refreshes=mean(x['refreshes'] for x in per),
                        peak_charged_bytes=max(x['peak'] for x in per),
                        paths=json.dumps(per[-1]['paths'], sort_keys=True), exec_args=per[-1]['exec_args']))
    return out


if __name__ == '__main__':
    main()
