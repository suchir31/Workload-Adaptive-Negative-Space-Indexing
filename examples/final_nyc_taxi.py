"""NYC-only frozen Phase3 evaluation; run with python -m examples.final_nyc_taxi."""
import argparse
import csv
from dataclasses import asdict
import hashlib
import json
import platform
import random
import statistics as stats
import subprocess
import sys
from pathlib import Path
from time import perf_counter

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq

from certskip import Interval as I, Region as R, Workload
from certskip.experiments import _rows
from certskip.phase3 import Phase3CertSkip, execute_fast, BypassPolicy
from examples.phase3_scalability import real_nyc_workload

VARIANTS = ('duckdb', 'disabled', 'static', 'adaptive')


def digest(p):
    return hashlib.sha256(Path(p).read_bytes()).hexdigest()


def save_csv(p, rows):
    with p.open('w', newline='') as f:
        w = csv.DictWriter(f, fieldnames=sorted({k for r in rows for k in r}))
        w.writeheader()
        w.writerows(rows)


def main():
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument('--output', type=Path, default=Path('results/final-nyc-taxi'))
    ap.add_argument('--dataset', type=Path, default=Path('data/real/nyc_taxi_60rg.parquet'))
    ap.add_argument('--repeats', type=int, default=5)
    args = ap.parse_args()
    if args.repeats < 5:
        ap.error('Five or more repetitions required')
    root = args.output
    if root.exists():
        ap.error('Output exists; preserve prior artifacts by choosing a new directory')
    root.mkdir(parents=True)
    path = args.dataset.resolve()
    pf = pq.ParquetFile(path)
    con = duckdb.connect()
    con.read_parquet(str(path)).create_view('certskip_input')
    training, high = real_nyc_workload(path)
    routes = con.execute('''SELECT PULocationID, DOLocationID, count(*) c FROM certskip_input
        WHERE PULocationID BETWEEN 1 AND 263 AND DOLocationID BETWEEN 1 AND 263
        GROUP BY 1,2 HAVING c BETWEEN 5 AND 50 ORDER BY 1,2 LIMIT 16''').fetchall()
    frequent = con.execute('''SELECT PULocationID, DOLocationID, count(*) c FROM certskip_input
        WHERE PULocationID BETWEEN 1 AND 263 AND DOLocationID BETWEEN 1 AND 263
        GROUP BY 1,2 ORDER BY c DESC,1,2 LIMIT 8''').fetchall()
    def queries(rs):
        return [R.of(PULocationID=I.eq(int(p)), DOLocationID=I.eq(int(d)), VendorID=I.eq(2))
                for p, d, _ in rs]
    shifted, zero = queries(routes[8:]), queries(frequent)
    rng = random.Random(71)
    streams = {'high': [rng.choice(high) for _ in range(40)],
               'partial': [rng.choice(high if i % 2 == 0 else zero) for i in range(40)],
               'zero': [rng.choice(zero) for _ in range(40)],
               'shift': [rng.choice(high if i < 200 else shifted) for i in range(400)]}
    allqs = list(dict.fromkeys(q for qs in streams.values() for q in qs))
    truth = {q: _rows(con.execute('SELECT * FROM certskip_input WHERE ' + q.sql()).fetch_arrow_table()) for q in allqs}
    distributions = con.execute('SUMMARIZE certskip_input').fetchall()
    core = sorted(list(Path('certskip').glob('*.py')) + list(Path('cpp').glob('*.*')))
    hashes = {str(p): digest(p) for p in core}
    manifest = dict(dataset=str(path), source='https://d37ci6vzurychx.cloudfront.net/trip-data/yellow_tripdata_2024-01.parquet',
        preparation='HANDOVER.md: pq.write_table(pq.read_table(source), target, row_group_size=50000)',
        source_sha256=digest(path.parent / 'yellow_tripdata_2024-01.parquet'), sha256=digest(path),
        file_bytes=path.stat().st_size, rows=pf.metadata.num_rows, row_groups=pf.num_row_groups,
        schema=str(pf.schema_arrow), distributions=distributions, rare_routes=routes, frequent_routes=frequent,
        python=sys.version, platform=platform.platform(), machine=platform.machine(), pyarrow=pa.__version__, duckdb=duckdb.__version__,
        git_commit=subprocess.check_output(['git','rev-parse','HEAD'], text=True).strip(), core_sha256=hashes,
        command=' '.join(sys.argv), repeats=args.repeats, seed=71, budgets=[32768,98304],
        cache='Warm OS cache; no physical disk I/O measurement', projection='SELECT *',
        correctness='Exact duplicate-preserving row multisets against reused native DuckDB, outside latency timers',
        memory_scope='Frozen session.resident_bytes (charged index, reader metadata, refresh state, reserve); excludes query outputs, history, transient allocations and DuckDB/process memory. Not RSS or peak allocator memory.',
        warmup='Every distinct query on disposable sessions before repetitions; one direct execution per measured session to warm readers/connection without observing future queries.',
        coverage='High uses historical rare routes; partial alternates high and frequent routes; zero uses frequent routes disjoint from training. Names denote initial workload coverage, not a guaranteed pruning rate after adaptation.',
        recovery='First post-shift 20-query block reaching 90% of pre-shift queries 101-200 certificate skips, sustained in the next block. NA if pre-shift certificate skips zero or no recovery.',
        bypass_policy=asdict(BypassPolicy()),
        streams={name:[q.to_dict() for q in qs] for name,qs in streams.items()},
        training=[q.to_dict() for q in high])
    # Record the actual broader training predicates, not their VendorID refinements.
    manifest['training'] = [R.of(PULocationID=I.eq(int(p)),DOLocationID=I.eq(int(d))).to_dict() for p,d,_ in routes[:8]]
    (root/'manifest.json').write_text(json.dumps(manifest, indent=2, default=str))
    def make(v,b):
        return Phase3CertSkip([path], memory_budget=b, epoch_size=20 if v=='adaptive' else 10**9,
                             window_size=40, candidate_limit=48, candidate_strategy='queries')
    # Untimed warm-up on disposable state; no future queries reach measured adaptive sessions.
    for v in VARIANTS[1:]:
        with make(v,98304) as s:
            if v != 'disabled':
                s.train(training)
            for q in allqs:
                r=s.execute(q)
                assert _rows(r.table)==truth[q], ('warmup',v,q)
                assert s.resident_bytes<=98304, ('warmup memory',v)
    rows, builds = [], []
    started=perf_counter()
    try:
        for rep in range(1,args.repeats+1):
            cases=[(b,sc) for b in (32768,98304) for sc in streams]
            random.Random(71+rep).shuffle(cases)
            for budget,scenario in cases:
                sessions={v:make(v,budget) for v in VARIANTS[1:]}
                try:
                    for v,s in sessions.items():
                        t=perf_counter()
                        if v!='disabled':
                            s.train(training)
                        build=perf_counter()-t if v!='disabled' else 0
                        assert s.resident_bytes<=budget, ('build memory',v,budget)
                        builds.append(dict(rep=rep,budget=budget,scenario=scenario,variant=v,seconds=build,
                                           charged=s.resident_bytes,index_bytes=s.index.memory_bytes,selected=len(s.index)))
                        s._connection=duckdb.connect()
                        s._connection.execute('SELECT 1').fetchall()
                        q=high[0]  # only pre-shift training-family query
                        r=execute_fast(s.paths,q,None if v=='disabled' else s.index,
                                       reader_pool=s._reader_pool,connection=s._connection,**s._exec)
                        assert _rows(r.table)==truth[q]
                        assert s.resident_bytes<=budget
                    for qi,q in enumerate(streams[scenario],1):
                        order=list(VARIANTS)
                        random.Random(rep*10000+qi+budget).shuffle(order)
                        for pos,v in enumerate(order):
                            s=sessions.get(v)
                            n=s.refresh_count if s else 0
                            t=perf_counter()
                            if s:
                                result=s.execute(q)
                                table,st=result.table,result.stats
                            else:
                                table=con.execute('SELECT * FROM certskip_input WHERE '+q.sql()).fetch_arrow_table()
                                st=None
                            wall=perf_counter()-t
                            correct=_rows(table)==truth[q]
                            charged=s.resident_bytes if s else 0
                            row=dict(rep=rep,budget=budget,scenario=scenario,variant=v,query=qi,order=pos,
                                seconds=wall,result_rows=table.num_rows,correct=correct,charged=charged,
                                index_bytes=s.index.memory_bytes if s else 0,selected=len(s.index) if s else 0,
                                refresh_seconds=s.last_build.total_seconds if s and s.refresh_count!=n else 0,
                                groups_skipped=st.row_groups_skipped if st else None,
                                groups_read=st.row_groups_read if st else None,
                                certificate_skips=st.row_groups_skipped_by_certificates if st else None,
                                estimated_bytes_avoided=st.estimated_bytes_skipped if st else None,
                                path=getattr(st,'execution_path','duckdb'),reason=getattr(st,'path_reason',''),
                                adaptive_index_bypassed=s.is_bypassed if s else False)
                            rows.append(row)
                            if not correct or charged>budget:
                                raise RuntimeError(('STOP: correctness or memory violation',row))
                finally:
                    for s in sessions.values(): s.close()
                print(rep,budget,scenario,'done',round(perf_counter()-started,1),'s',flush=True)
    finally:
        save_csv(root/'queries.csv',rows)
        save_csv(root/'builds.csv',builds)
        (root/'raw.json').write_text(json.dumps(dict(queries=rows,builds=builds),indent=2))
        con.close()
    assert hashes=={str(p):digest(p) for p in core}, 'Core changed during measurement'
    assert manifest['sha256']==digest(path),'Dataset changed'
    manifest.update(checked_queries=len(rows),correctness_mismatches=sum(not r['correct'] for r in rows),
                    all_within_budget=True,core_unchanged=True,measurement_wall_seconds=perf_counter()-started)
    (root/'manifest.json').write_text(json.dumps(manifest,indent=2,default=str))
    analyze(root,rows,builds,manifest)


def analyze(root,rows,builds,manifest):
    import matplotlib
    matplotlib.use('Agg')
    import matplotlib.pyplot as plt
    summary=[]
    for budget in (32768,98304):
        for sc in ('high','partial','zero','shift'):
            baseline=[r['seconds'] for r in rows if r['budget']==budget and r['scenario']==sc and r['variant']=='duckdb']
            for v in VARIANTS:
                rs=[r for r in rows if r['budget']==budget and r['scenario']==sc and r['variant']==v]
                walls=sorted(r['seconds'] for r in rs)
                bs=[r for r in builds if r['budget']==budget and r['scenario']==sc and r['variant']==v]
                recovery=[]
                if sc=='shift' and v!='duckdb':
                    for rep in range(1,manifest['repeats']+1):
                        qs=[r for r in rs if r['rep']==rep]
                        blocks=[stats.mean(r['certificate_skips'] for r in qs[i:i+20]) for i in range(0,400,20)]
                        target=.9*stats.mean(blocks[5:10])
                        recovery.append(next((i*20-200 for i in range(11,20) if blocks[i-1]>=target and blocks[i]>=target),None) if target else None)
                summary.append(dict(budget=budget,scenario=sc,variant=v,samples=len(rs),
                    p50_ms=stats.median(walls)*1000,p95_ms=walls[int(.95*(len(walls)-1))]*1000,
                    speedup_p50=stats.median(baseline)/stats.median(walls),
                    total_seconds_per_rep=sum(walls)/manifest['repeats'],
                    build_seconds=stats.mean(r['seconds'] for r in bs) if bs else 0,
                    refresh_seconds_per_rep=sum(r['refresh_seconds'] for r in rs)/manifest['repeats'],
                    pruning_pct=100*stats.mean(r['groups_skipped'] for r in rs)/60 if v!='duckdb' else None,
                    certificate_pruning_pct=100*stats.mean(r['certificate_skips'] for r in rs)/60 if v!='duckdb' else None,
                    post_shift_pruning_pct=100*stats.mean(r['groups_skipped'] for r in rs if r['query']>200)/60 if sc=='shift' and v!='duckdb' else None,
                    estimated_bytes_avoided_per_query=stats.mean(r['estimated_bytes_avoided'] for r in rs) if v!='duckdb' else None,
                    peak_observed_charged_bytes=max(r['charged'] for r in rs),
                    peak_index_bytes=max(r['index_bytes'] for r in rs),
                    execution_bypass_pct=100*stats.mean(r['path']=='duckdb' for r in rs) if v!='duckdb' else None,
                    index_bypass_pct=100*stats.mean(r['adaptive_index_bypassed'] for r in rs),
                    recovery_queries=json.dumps(recovery),mismatches=sum(not r['correct'] for r in rs)))
    save_csv(root/'summary.csv',summary)
    for metric,name,ylabel in [('p50_ms','latency','p50 latency (ms; refresh included)'),('certificate_pruning_pct','pruning','Certificate row groups skipped (%)')]:
        fig,axs=plt.subplots(1,2,figsize=(12,4))
        for ax,b in zip(axs,(32768,98304)):
            for k,v in enumerate(VARIANTS):
                vals=[next(s[metric] for s in summary if s['budget']==b and s['scenario']==sc and s['variant']==v) for sc in ('high','partial','zero','shift')]
                ax.bar([x+k*.19 for x in range(4)],[x or 0 for x in vals],width=.18,label=v)
            ax.set_xticks([x+.285 for x in range(4)],['high','partial','zero','shift'])
            ax.set_title(f'{b//1024} KiB');ax.set_ylabel(ylabel);ax.legend(fontsize=8)
        if name=='pruning': fig.suptitle('DuckDB pruning is not instrumented; its bar is omitted (zero height)')
        fig.tight_layout();fig.savefig(root/f'{name}.png',dpi=160);plt.close(fig)
    fig,axs=plt.subplots(1,2,figsize=(12,4))
    for ax,b in zip(axs,(32768,98304)):
        for v in VARIANTS[1:]:
            vals=[100*stats.mean(r['certificate_skips'] for r in rows if r['budget']==b and r['scenario']=='shift' and r['variant']==v and i<r['query']<=i+20)/60 for i in range(0,400,20)]
            ax.plot(range(20,401,20),vals,label=v)
        ax.axvline(200,color='gray',linestyle='--');ax.set_title(f'{b//1024} KiB');ax.set_xlabel('Query (20-query blocks)');ax.set_ylabel('Certificate pruning (%)');ax.legend()
    fig.tight_layout();fig.savefig(root/'adaptive_recovery.png',dpi=160);plt.close(fig)
    lines=['# Final NYC Taxi evaluation','',
           '| Budget KiB | Workload | Variant | p50 ms | p95 ms | Speedup | Cert pruning % | Refresh s/run |',
           '|---:|---|---|---:|---:|---:|---:|---:|']
    for s in summary:
        prune='NA' if s['certificate_pruning_pct'] is None else f"{s['certificate_pruning_pct']:.2f}"
        lines.append(f"| {s['budget']//1024} | {s['scenario']} | {s['variant']} | {s['p50_ms']:.3f} | {s['p95_ms']:.3f} | {s['speedup_p50']:.2f}× | {prune} | {s['refresh_seconds_per_rep']:.3f} |")
    (root/'FINDINGS.md').write_text('\n'.join(lines)+'\n')
    print('DONE',len(rows),'verified timed queries',flush=True)


if __name__=='__main__':
    main()
