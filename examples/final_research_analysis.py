"""Offline research analysis. Reads recorded CSV/JSON only; never executes queries."""
import argparse
import csv
import hashlib
import json
import math
import platform
import statistics as st
from collections import defaultdict
from pathlib import Path

import numpy as np
import matplotlib
matplotlib.use('Agg')
import matplotlib.pyplot as plt

NYC = Path('results/final-nyc-taxi')
SYN = Path('results/performance-20261204')
SIZES = ['synth_10MB','synth_100MB','synth_500MB','synth_1GB']
VARIANTS = ['duckdb','disabled','static','adaptive']
COLORS = dict(duckdb='#555555',disabled='#E69F00',static='#0072B2',adaptive='#009E73',
              duckdb_session='#555555',phase3_original='#E69F00',combined='#0072B2')


def sha(p):
    return hashlib.sha256(p.read_bytes()).hexdigest()


def read(p):
    with p.open() as f: return list(csv.DictReader(f))


def save(p, rows):
    with p.open('w',newline='') as f:
        w=csv.DictWriter(f,fieldnames=list(dict.fromkeys(k for r in rows for k in r)))
        w.writeheader();w.writerows(rows)


def p95(values, stage):
    a=sorted(values); pos=.95*(len(a)-1)
    return a[int(pos) if stage=='nyc_final' else round(pos)]


def crossing(savings, cost):
    margin=np.cumsum(savings)-cost
    first=next((i+1 for i,x in enumerate(margin) if x>=0),None)
    suffix=np.minimum.accumulate(margin[::-1])[::-1]
    sustained=next((i+1 for i,x in enumerate(suffix) if x>=0),None)
    return first,sustained,float(margin[-1])


def estimate(cost,saving):
    return math.ceil(cost/saving) if saving>0 else None


def normalize():
    rows=[]
    for stage,root in [('nyc_final',NYC),('mac_execution_study',SYN)]:
        for r in read(root/'queries.csv'):
            if stage!='nyc_final' and r['dataset'] not in SIZES: continue
            assert r['correct']=='True',r
            rows.append(dict(stage=stage,dataset='nyc_taxi' if stage=='nyc_final' else r['dataset'],
                budget=int(r['budget']) if stage=='nyc_final' else 98304,
                scenario=r['scenario'],variant=r['variant'],rep=int(r.get('rep',r.get('repetition'))),
                query=int(r.get('query',r.get('query_id'))),seconds=float(r.get('seconds',r.get('wall_seconds'))),
                cert=float(r.get('certificate_skips',r.get('cert','0')) or 0),
                groups=int(r.get('groups_read',r.get('row_groups_read')) or 0)+int(r.get('groups_skipped',r.get('row_groups_skipped')) or 0),
                result_rows=int(r['result_rows']),refresh=float(r.get('refresh_seconds',0))))
    return rows


def main():
    ap=argparse.ArgumentParser(description=__doc__)
    ap.add_argument('--output',type=Path,default=Path('results/final-research-analysis'))
    root=ap.parse_args().output
    if root.exists(): ap.error('Output exists; choose a fresh directory to preserve results')
    root.mkdir(parents=True)
    sources=[p for d in (NYC,SYN) for p in d.iterdir() if p.suffix in ('.csv','.json')]
    sources += [Path('examples/final_nyc_taxi.py'),Path('examples/performance_benchmark.py')]
    before={str(p):sha(p) for p in sources}
    core={str(p):sha(p) for d in ('certskip','cpp') for p in Path(d).rglob('*') if p.is_file() and p.suffix in ('.py','.cpp','.hpp','.so')}
    manifests={str(d):json.loads((d/'manifest.json').read_text()) for d in (NYC,SYN)}
    assert all('macOS' in m['platform'] for m in manifests.values()),'Primary source must be Mac, not WSL2'
    rows=normalize()
    grouped=defaultdict(list)
    for r in rows: grouped[tuple(r[k] for k in ('stage','dataset','budget','scenario','variant'))].append(r)
    index={(r['stage'],r['dataset'],r['budget'],r['scenario'],r['variant'],r['rep'],r['query']):r for r in rows}
    assert len(index)==len(rows),'Duplicate query/repetition keys'
    def paired(rs,baseline,scenario=None):
        pairs=[]
        for r in rs:
            key=(r['stage'],r['dataset'],r['budget'],scenario or r['scenario'],baseline,r['rep'],r['query'])
            b=index[key];assert b['result_rows']==r['result_rows'],'Projection/result mismatch'
            pairs.append((r,b))
        return pairs
    variability=[]; rep_rows=[]; verification=[]
    for key,rs in grouped.items():
        stage,dataset,budget,scenario,v=key
        meta=dict(stage=stage,dataset=dataset,budget_bytes=budget,scenario=scenario,variant=v)
        native='duckdb' if stage=='nyc_final' else 'duckdb_session'
        refs=[('native',native,None)]
        if stage=='nyc_final':refs.append(('same_engine','disabled',None))
        elif v=='combined':refs.append(('same_engine','combined','no_coverage'))
        x=[r['seconds']*1000 for r in rs]
        medians=[st.median(r['seconds']*1000 for r in rs if r['rep']==rep) for rep in sorted({r['rep'] for r in rs})]
        variability.append(dict(**meta,repetitions=len(medians),timed_queries=len(rs),mean_ms=st.mean(x),
            median_ms=st.median(x),p25_ms=float(np.quantile(x,.25)),p75_ms=float(np.quantile(x,.75)),
            iqr_ms=float(np.quantile(x,.75)-np.quantile(x,.25)),p95_ms=p95(x,stage),
            query_sample_sd_ms=st.stdev(x),rep_median_min_ms=min(medians),rep_median_max_ms=max(medians),
            rep_median_sd_ms=st.stdev(medians)))
        for rep in sorted({r['rep'] for r in rs}):
            rr=[r for r in rs if r['rep']==rep]
            for ref,base,sc in refs:
                pp=paired(rr,base,sc)
                xx=[r['seconds'] for r,b in pp];yy=[b['seconds'] for r,b in pp]
                rep_rows.append(dict(**meta,rep=rep,baseline_type=ref,baseline=base,baseline_scenario=sc or scenario,
                    queries=len(rr),median_ms=1000*st.median(xx),mean_ms=1000*st.mean(xx),
                    median_speedup=st.median(yy)/st.median(xx),total_speedup=sum(yy)/sum(xx),
                    paired_query_speedup_median=st.median(b/r for r,b in zip(xx,yy)),
                    paired_saving_mean_ms=1000*st.mean(b-r for r,b in zip(xx,yy)),
                    paired_saving_median_ms=1000*st.median(b-r for r,b in zip(xx,yy))))
    # Check source summaries with their original percentile convention.
    for stage,d in [('nyc_final',NYC),('mac_execution_study',SYN)]:
        for s in read(d/'summary.csv'):
            if stage!='nyc_final' and s['dataset'] not in SIZES:continue
            key=(stage,'nyc_taxi' if stage=='nyc_final' else s['dataset'],int(s['budget']) if stage=='nyc_final' else 98304,s['scenario'],s['variant'])
            rs=grouped[key];x=[r['seconds']*1000 for r in rs]
            for metric,actual in [('p50_ms',st.median(x)),('p95_ms',p95(x,stage))]:
                delta=actual-float(s[metric]); assert abs(delta)<1e-8,(key,metric,delta)
                verification.append(dict(stage=stage,dataset=key[1],scenario=s['scenario'],variant=s['variant'],budget=key[2],metric=metric,recorded=float(s[metric]),recalculated=actual,delta=delta))
    # Cross-check existing NYC repetition medians and totals as well.
    for s in read(NYC/'repetitions.csv'):
        rs=grouped[('nyc_final','nyc_taxi',int(s['budget']),s['scenario'],s['variant'])]
        x=[r['seconds'] for r in rs if r['rep']==int(s['rep'])]
        assert abs(st.median(x)*1000-float(s['p50_ms']))<1e-8
        assert abs(sum(x)-float(s['total_seconds']))<1e-8
    save(root/'latency_variability.csv',variability);save(root/'per_repetition.csv',rep_rows);save(root/'source_verification.csv',verification)
    builds=read(NYC/'builds.csv'); synbuild={r['dataset']:float(r['build_seconds']) for r in read(SYN/'builds.csv')}
    break_rows=[]; curves={}
    for key,rs in grouped.items():
        stage,dataset,budget,scenario,v=key
        if stage=='nyc_final' and v not in ('static','adaptive'):continue
        if stage!='nyc_final' and (v!='combined' or scenario!='coverage'):continue
        refs=[('duckdb',None),('disabled',None)] if stage=='nyc_final' else [('duckdb_session',None),('combined','no_coverage')]
        costs={rep:next(float(b['seconds']) for b in builds if int(b['budget'])==budget and b['scenario']==scenario and b['variant']==v and int(b['rep'])==rep) if stage=='nyc_final' else synbuild[dataset] for rep in {r['rep'] for r in rs}}
        for base,sc in refs:
            pp=paired(rs,base,sc)
            for rep in list(sorted(costs))+['mean_sequence']:
                pairs=[(r,b) for r,b in pp if rep=='mean_sequence' or r['rep']==rep]
                xx=[r['seconds'] for r,b in pairs];yy=[b['seconds'] for r,b in pairs]
                cost=st.mean(costs.values()) if rep=='mean_sequence' else costs[rep]
                qs=sorted({r['query'] for r,b in pairs})
                seqx=[st.mean(r['seconds'] for r,b in pairs if r['query']==q) for q in qs]
                seqy=[st.mean(b['seconds'] for r,b in pairs if r['query']==q) for q in qs]
                first,sustained,final=crossing(np.array(seqy)-seqx,cost)
                dm=st.mean(yy)-st.mean(xx);dmed=st.median(yy)-st.median(xx)
                break_rows.append(dict(stage=stage,dataset=dataset,budget_bytes=budget,scenario=scenario,variant=v,baseline=base,
                    baseline_scenario=sc or scenario,rep=rep,build_samples=len(costs) if stage=='nyc_final' and rep=='mean_sequence' else 1,
                    build_seconds=cost,sequence_queries=len(qs),mean_saving_ms=dm*1000,median_latency_difference_ms=dmed*1000,
                    paired_saving_median_ms=1000*st.median(b-r for r,b in zip(xx,yy)),
                    estimated_queries_mean=estimate(cost,dm),estimated_queries_median=estimate(cost,dmed),
                    first_observed_crossing=first,sustained_observed_crossing=sustained,
                    observed_status='No break-even observed.' if first is None else 'Crossing observed' if rep!='mean_sequence' else 'Crossing of mean sequence (not an individual run)',
                    final_net_saving_seconds=final,indexed_total_with_build_seconds=cost+sum(seqx),baseline_total_seconds=sum(seqy),
                    refresh_seconds_included=st.mean([sum(r['refresh'] for r,b in pairs if r['rep']==rp) for rp in {r['rep'] for r,b in pairs}]),
                    build_scope='per-repetition session build' if stage=='nyc_final' else 'one measured prepare+pack cost reused across latency repetitions; index-only budget',
                    build_amortized_at_end=final>=0))
                if rep=='mean_sequence':curves[(stage,dataset,budget,scenario,v,base)]=(np.arange(1,len(qs)+1),np.cumsum(seqx)+cost,np.cumsum(seqy),first,cost)
    save(root/'break_even.csv',break_rows)
    coverage=[];tails=[]
    for key,rs in grouped.items():
        stage,dataset,budget,scenario,v=key
        if stage!='nyc_final':continue
        x=[r['seconds']*1000 for r in rs]
        for ref in ('duckdb','disabled'):
            pp=paired(rs,ref);b=[r['seconds']*1000 for _,r in pp]
            tails.append(dict(budget_bytes=budget,scenario=scenario,variant=v,baseline=ref,p50_ms=st.median(x),p95_ms=p95(x,stage),
                p50_speedup=st.median(b)/st.median(x),p95_speedup=p95(b,stage)/p95(x,stage),
                p95_reduction_pct=100*(1-p95(x,stage)/p95(b,stage)),p95_saving_ms=p95(b,stage)-p95(x,stage),
                effect='improves' if p95(x,stage)<p95(b,stage) else 'worsens' if p95(x,stage)>p95(b,stage) else 'equal'))
        if v!='static':continue
        pp=paired(rs,'disabled'); b=[r['seconds']*1000 for _,r in pp]
        repdata=[r for r in rep_rows if r['stage']==stage and r['budget_bytes']==budget and r['scenario']==scenario and r['variant']==v and r['baseline_type']=='same_engine']
        coverage.append(dict(budget_bytes=budget,scenario=scenario,certificate_pruning_pct=100*sum(r['cert'] for r in rs)/sum(r['groups'] for r in rs),
            static_p50_ms=st.median(x),disabled_p50_ms=st.median(b),same_engine_p50_speedup=st.median(b)/st.median(x),
            p50_reduction_pct=100*(1-st.median(x)/st.median(b)),mean_saving_ms=st.mean(b)-st.mean(x),
            median_latency_difference_ms=st.median(b)-st.median(x),paired_saving_median_ms=st.median(y-z for z,y in zip(x,b)),
            static_p95_ms=p95(x,stage),disabled_p95_ms=p95(b,stage),p95_saving_ms=p95(b,stage)-p95(x,stage),
            p95_speedup=p95(b,stage)/p95(x,stage),rep_speedup_min=min(r['median_speedup'] for r in repdata),
            rep_speedup_max=max(r['median_speedup'] for r in repdata),rep_speedups=json.dumps([r['median_speedup'] for r in repdata])))
    save(root/'coverage_speedup.csv',coverage);save(root/'nyc_tail_latency.csv',tails)
    plots(root,variability,coverage,curves,tails)
    report(root,break_rows,coverage,variability,rep_rows,tails)
    assert before=={str(p):sha(p) for p in sources},'Source artifact changed'
    assert core=={p:sha(Path(p)) for p in core},'Core changed'
    manifest=dict(sources_sha256=before,core_sha256=core,core_and_sources_unchanged=True,
        source_environments={k:{f:m.get(f) for f in ('platform','machine','python','duckdb','pyarrow','repeats','budget','budgets')} for k,m in manifests.items()},
        script_sha256=sha(Path(__file__)),analysis_environment=dict(python=platform.python_version(),numpy=np.__version__,matplotlib=matplotlib.__version__),
        command=f'MPLCONFIGDIR=/tmp/certskip-mpl .venv/bin/python -m examples.final_research_analysis --output {root}',
        definitions=dict(units='Input seconds, output latency milliseconds; build and cumulative times seconds',
            p50='statistics.median',p25_p75='numpy.quantile linear interpolation',
            p95='Preserves source convention: NYC sorted[floor(.95*(n-1))]; synthetic sorted[round(.95*(n-1))]. Not interpolation.',
            standard_deviation='Sample SD (ddof=1); individual query SD includes workload heterogeneity, not uncertainty of independent repetitions.',
            errorbars='Observed min/max of five repetition medians, centered on median of the five medians; not confidence intervals.',
            scatter_errorbars='Min/max of five paired-by-repetition ratios of medians; marker is median of these ratios. CSV also gives pooled ratio of medians.',
            pairing='Identical stage/dataset/budget/scenario/repetition/query ID; synthetic combined coverage paired with combined no_coverage on identical queries.',
            estimated_break_even='ceil(mean build cost / positive mean saving) or ceil(mean build cost / positive difference of pooled medians); undefined for nonpositive savings.',
            observed_break_even='First sequence position where cumulative baseline minus cumulative indexed execution >= build; sustained crossing additionally stays ahead through the observed horizon. mean_sequence averages matching positions across repeats; never concatenates repetitions.',
            refresh='Already inside measured query seconds; reported separately, never added a second time.',
            repetitions='Five repeated runs on one machine; not independent machines or datasets. Synthetic has one build measurement, not five.',
            comparison_scope='NYC final session separate from historical Mac execution study; no WSL2 timing included.'),
        missing_or_limited=['Synthetic build variability unrecorded (one build per dataset).',
            'Synthetic individual repetition horizon is only eight queries; extrapolated break-even is not observed.',
            'No cold-read or physical I/O data used. No confidence intervals or exact pruning threshold inferred.',
            'Query result hashes are not stored; correctness is inherited from original run flags, not re-executed.',
            'Primary synthetic doc snapshot omits queries.csv; full raw data exists in results/performance-20261204.'],
        verified_summary_values=len(verification),nyc_timed_rows=sum(r['stage']=='nyc_final' for r in rows),synthetic_timed_rows=sum(r['stage']!='nyc_final' for r in rows),benchmarks_rerun=False)
    (root/'manifest.json').write_text(json.dumps(manifest,indent=2))
    print('DONE',root,'summary values verified:',len(verification))


def plots(root,variability,coverage,curves,tails):
    plt.rcParams.update({'font.size':10,'axes.spines.top':False,'axes.spines.right':False,'pdf.fonttype':42,'svg.fonttype':'none'})
    def finish(fig,name):
        fig.tight_layout();fig.savefig(root/(name+'.png'),dpi=220);fig.savefig(root/(name+'.pdf'));plt.close(fig)
    fig,axs=plt.subplots(2,2,figsize=(12,8))
    for ax,(budget,scenario) in zip(axs.flat,[(32768,'high'),(98304,'high'),(32768,'shift'),(98304,'shift')]):
        for v in ('static','adaptive'):
            q,y,b,first,cost=curves[('nyc_final','nyc_taxi',budget,scenario,v,'duckdb')]
            ax.plot(np.r_[0,q],np.r_[cost,y],label=v+' + build',color=COLORS[v])
            if first:ax.scatter(first,y[first-1],color=COLORS[v],s=20)
        for base in ('duckdb','disabled'):
            q,y,b,first,cost=curves[('nyc_final','nyc_taxi',budget,scenario,'static',base)]
            ax.plot(np.r_[0,q],np.r_[0,b],label=base,color=COLORS[base],linestyle='--')
        ax.set_title(f'{scenario}, {budget//1024} KiB');ax.set_xlabel('Queries');ax.set_ylabel('Cumulative seconds');ax.legend(fontsize=8)
    fig.suptitle('Mean of five matched sequences; initial build included\nDots: first crossing against DuckDB (see CSV for each repetition)',fontsize=11)
    finish(fig,'break_even')
    fig,axs=plt.subplots(1,2,figsize=(11,4))
    for ax,b in zip(axs,(32768,98304)):
        for i,sc in enumerate(('zero','partial','high')):
            r=next(r for r in coverage if r['budget_bytes']==b and r['scenario']==sc)
            speeds=json.loads(r['rep_speedups']);y=st.median(speeds)
            ax.errorbar(r['certificate_pruning_pct'],y,yerr=[[y-min(speeds)],[max(speeds)-y]],fmt='o',capsize=5,color=['#E69F00','#009E73','#0072B2'][i])
            ax.annotate(sc,(r['certificate_pruning_pct'],y),xytext=(5,8),textcoords='offset points')
        ax.axhline(1,color='gray',linestyle='--');ax.set_xlim(-6,102);ax.set_ylim(.8,2.7)
        ax.set_title(f'{b//1024} KiB');ax.set_xlabel('Actual certificate row-group pruning (%)');ax.set_ylabel('Same-engine p50 speedup')
    fig.suptitle('Markers: median of five repetition speedups; bars: observed min–max',fontsize=11)
    finish(fig,'coverage_speedup')
    # Need per-repetition medians, not just pooled medians, for correctly centered ranges.
    reps=read(root/'per_repetition.csv')
    def medrange(stage,d,b,sc,v):
        rr=[float(r['median_ms']) for r in reps if r['stage']==stage and r['dataset']==d and int(r['budget_bytes'])==b and r['scenario']==sc and r['variant']==v and r['baseline_type']=='native']
        return st.median(rr),min(rr),max(rr)
    fig,axs=plt.subplots(1,2,figsize=(12,4))
    for ax,sc in zip(axs,('coverage','no_coverage')):
        for j,v in enumerate(('duckdb_session','phase3_original','combined')):
            r=[medrange('mac_execution_study',d,98304,sc,v) for d in SIZES];ys=np.array([a[0] for a in r])
            ax.errorbar(np.arange(4)+(j-1)*.08,ys,yerr=[ys-np.array([a[1] for a in r]),np.array([a[2] for a in r])-ys],marker='o',capsize=4,label=v,color=COLORS[v])
        ax.set_xticks(range(4),['10 MB','100 MB','500 MB','1 GB']);ax.set_yscale('log');ax.set_ylabel('Median latency (ms, log scale)');ax.set_title(sc);ax.legend(fontsize=8)
    fig.suptitle('Primary Mac execution study, 96 KiB index budget\nMedian of five repetition medians; error bars = observed min–max',fontsize=11)
    finish(fig,'synthetic_latency_errorbars')
    fig,axs=plt.subplots(1,2,figsize=(12,4))
    for ax,b in zip(axs,(32768,98304)):
        for j,v in enumerate(VARIANTS):
            r=[medrange('nyc_final','nyc_taxi',b,sc,v) for sc in ('high','partial','zero','shift')];ys=np.array([a[0] for a in r])
            ax.errorbar(np.arange(4)+(j-1.5)*.15,ys,yerr=[ys-np.array([a[1] for a in r]),np.array([a[2] for a in r])-ys],fmt='o',capsize=4,label=v,color=COLORS[v])
        ax.set_xticks(range(4),['high','partial','zero','shift']);ax.set_ylabel('Median latency (ms)');ax.set_title(f'{b//1024} KiB');ax.legend(fontsize=8)
    fig.suptitle('NYC: median of five repetition medians; error bars = observed min–max',fontsize=11)
    finish(fig,'nyc_latency_errorbars')
    fig,axs=plt.subplots(2,4,figsize=(15,7),sharey=True)
    for i,b in enumerate((32768,98304)):
        for j,sc in enumerate(('high','partial','zero','shift')):
            ax=axs[i,j]
            for k,v in enumerate(VARIANTS):
                r=next(r for r in tails if r['budget_bytes']==b and r['scenario']==sc and r['variant']==v and r['baseline']=='duckdb')
                ax.bar(k-.18,r['p50_ms'],width=.35,color=COLORS[v]);ax.bar(k+.18,r['p95_ms'],width=.35,color=COLORS[v],alpha=.45,hatch='//')
            ax.set_xticks(range(4),VARIANTS,rotation=30,ha='right');ax.set_title(f'{sc}, {b//1024} KiB');ax.set_ylabel('Latency (ms)')
    fig.suptitle('NYC pooled query latency: solid = p50; hatched = p95 (refresh included)',fontsize=12)
    finish(fig,'nyc_p50_p95')


def report(root,breaks,coverage,variability,reps,tails):
    def f(x,n=3):return 'NA' if x is None else f'{x:.{n}f}'
    def be(b,sc,v,base):return next(r for r in breaks if r['stage']=='nyc_final' and r['budget_bytes']==b and r['scenario']==sc and r['variant']==v and r['baseline']==base and r['rep']=='mean_sequence')
    lines=['# Final research evaluation enhancement','',
        'Offline analysis only. No benchmarks rerun, no optimization, no changes to core or source measurements. Primary Mac synthetic execution study and final NYC sessions are analyzed separately; no WSL2 measurements are included. All values derive from recorded query/build CSVs.','',
        '## Method and definitions','',
        'Five repetitions per configuration. NYC has 40 stationary or 400 shift queries per repetition; synthetic has eight. Matching query IDs and repetition IDs are paired within their original configuration. Synthetic combined/coverage is compared with combined/no_coverage on the same queries for the same-engine control; their build is measured once per dataset. NYC has a separate build per repetition. No unrelated build timings are substituted.', '',
        'Latency tables use pooled query medians. Mean savings = mean baseline minus mean indexed latency; median latency difference = difference of their pooled medians. The median of paired per-query differences is a separate quantity in CSV. Estimated break-even = ceiling(build / positive saving), with mean build for aggregate estimates. Nonpositive savings produce no finite estimate. Actual crossings use cumulative measured sequences plus initial build. First crossing and sustained crossing (stays ahead through the observed horizon) are both retained. Repetitions are never concatenated. Aggregate crossings use the mean matched sequence and are not individual observed runs.', '',
        'Adaptive query wall times already include synchronous refresh. Refresh is reported but never added again. Initial build is added exactly once. Query p25/p75 use linear quantiles; SD is sample SD. Source p95 conventions are preserved: NYC floor(0.95×(n−1)); synthetic rounded rank. Charts center on median of five repetition medians, with observed min–max error bars. These are not confidence intervals. Query variability includes workload heterogeneity; repetitions share a machine/cache and are not independent datasets.','',
        '## 1. Construction and break-even','',
        '### NYC high coverage, static certificates','',
        '| KiB | Baseline | Mean build ms | Mean saving ms | Difference of medians ms | Estimated queries (mean / median) | First crossing, five runs | Sustained crossing, five runs |',
        '|---:|---|---:|---:|---:|---|---|---|']
    for b in (32768,98304):
        for base in ('disabled','duckdb'):
            r=be(b,'high','static',base); rr=[x for x in breaks if x['stage']=='nyc_final' and x['budget_bytes']==b and x['scenario']=='high' and x['variant']=='static' and x['baseline']==base and x['rep']!='mean_sequence']
            lines.append(f"| {b//1024} | {base} | {r['build_seconds']*1000:.3f} | {r['mean_saving_ms']:.3f} | {r['median_latency_difference_ms']:.3f} | {r['estimated_queries_mean']} / {r['estimated_queries_median']} | {[x['first_observed_crossing'] for x in rr]} | {[x['sustained_observed_crossing'] for x in rr]} |")
    matched=be(98304,'high','static','duckdb')
    lines += ['', f"**Correction to the preliminary estimate:** the matching high-coverage build averages {matched['build_seconds']*1000:.3f} ms, not approximately 84 ms. This produces a median-difference estimate of {matched['estimated_queries_median']} queries against DuckDB, rather than 30, and a mean-savings estimate of {matched['estimated_queries_mean']}. The five actual crossings above are the stronger evidence: not all 40-query runs amortize. Initial-build samples from partial or shift configurations must not replace the high-coverage samples."]
    lines+=['','### NYC all workloads: build-inclusive totals and amortization','',
        'Mean of five matched sequences; a reported mean-sequence crossing does not imply every run crossed. Per-run crossings and final net savings are in `break_even.csv`.','',
        '| KiB | Workload | Variant | Baseline | Indexed + build s | Baseline s | Mean-sequence first / sustained crossing |',
        '|---:|---|---|---|---:|---:|---|']
    for r in breaks:
        if r['stage']=='nyc_final' and r['rep']=='mean_sequence':
            crossing_text='No break-even observed.' if r['first_observed_crossing'] is None else f"{r['first_observed_crossing']} / {r['sustained_observed_crossing']}"
            lines.append(f"| {r['budget_bytes']//1024} | {r['scenario']} | {r['variant']} | {r['baseline']} | {r['indexed_total_with_build_seconds']:.3f} | {r['baseline_total_seconds']:.3f} | {crossing_text} |")
    lines+=['','### Synthetic execution study (separate historical stage)','',
        '| Dataset | Baseline | Build ms (one sample) | Mean / median estimated queries | First crossing within 8-query mean sequence |',
        '|---|---|---:|---|---|']
    for r in breaks:
        if r['stage']!='nyc_final' and r['rep']=='mean_sequence':
            lines.append(f"| {r['dataset']} | {r['baseline']} ({r['baseline_scenario']}) | {r['build_seconds']*1000:.3f} | {r['estimated_queries_mean']} / {r['estimated_queries_median']} | {r['first_observed_crossing'] or 'No break-even observed.'} |")
    lines+=['','## 2. Certificate pruning and same-engine benefit','',
        '| KiB | Workload | Certificate pruning % | Same-engine p50 speedup | p50 reduction % (negative = overhead) | Mean saving ms | Median latency difference ms | p95 saving ms | Repetition speedup range |',
        '|---:|---|---:|---:|---:|---:|---:|---:|---|']
    for r in coverage:
        lines.append(f"| {r['budget_bytes']//1024} | {r['scenario']} | {r['certificate_pruning_pct']:.2f} | {r['same_engine_p50_speedup']:.3f}× | {r['p50_reduction_pct']:.2f} | {r['mean_saving_ms']:.3f} | {r['median_latency_difference_ms']:.3f} | {r['p95_saving_ms']:.3f} | {r['rep_speedup_min']:.3f}–{r['rep_speedup_max']:.3f}× |")
    lines+=['','The scatter uses actual certificate row-group pruning, not a workload-coverage label. Zero, partial and high also differ in selectivity, output size and composition; three conditions cannot establish an exact pruning threshold. Partial is a 50/50 mixture of cheap and expensive queries, so its median is especially unstable and can disagree with mean or total-runtime findings.','',
        '## 3. Variability and consistency','',
        'Full mean, median, p25, p75, IQR, p95, query SD and repetition-median range/SD are in `latency_variability.csv`. `per_repetition.csv` gives matching-run ratios of medians, total-time speedups and medians of matched per-query speedups. These are distinct statistics.','',
        '| Stage / dataset | Condition | Variant | KiB | Pooled median ms | Five-run median min–max ms | Run median speedup vs native min–max |',
        '|---|---|---|---:|---:|---|---|']
    for r in variability:
        if r['stage']=='mac_execution_study' and r['variant']!='combined':continue
        if r['stage']=='nyc_final' and r['budget_bytes']!=98304:continue
        rr=[x for x in reps if all(x[k]==r[k] for k in ('stage','dataset','budget_bytes','scenario','variant')) and x['baseline_type']=='native']
        lines.append(f"| {r['stage']} / {r['dataset']} | {r['scenario']} | {r['variant']} | {r['budget_bytes']//1024} | {r['median_ms']:.3f} | {r['rep_median_min_ms']:.3f}–{r['rep_median_max_ms']:.3f} | {min(x['median_speedup'] for x in rr):.3f}–{max(x['median_speedup'] for x in rr):.3f}× |")
    stable=[x for x in reps if x['stage']=='mac_execution_study' and x['variant']=='combined' and x['scenario']=='coverage' and x['baseline_type']=='native']
    slow=[x for x in reps if x['stage']=='mac_execution_study' and x['variant']=='combined' and x['scenario']=='no_coverage' and x['dataset'] in ('synth_500MB','synth_1GB') and x['baseline_type']=='native']
    lines += ['',f"All {len(stable)} synthetic covered dataset/repetition comparisons have p50 speedup above 1× (minimum {min(x['median_speedup'] for x in stable):.3f}×). Conversely, all {len(slow)} no-coverage comparisons at 500 MB and 1 GB are slower than native DuckDB (range {min(x['median_speedup'] for x in slow):.3f}–{max(x['median_speedup'] for x in slow):.3f}×). These are repeated-run observations, not confidence bounds."]
    lines+=['','## 4. NYC tail latency (96 KiB; both budgets in CSV)','',
        '| Workload | Variant | p50 ms | p95 ms | p95 speedup vs DuckDB | p95 speedup vs disabled | Tail reduction vs disabled % |',
        '|---|---|---:|---:|---:|---:|---:|']
    for r in tails:
        if r['budget_bytes']!=98304 or r['baseline']!='duckdb':continue
        s=next(x for x in tails if x['budget_bytes']==98304 and x['scenario']==r['scenario'] and x['variant']==r['variant'] and x['baseline']=='disabled')
        lines.append(f"| {r['scenario']} | {r['variant']} | {r['p50_ms']:.3f} | {r['p95_ms']:.3f} | {r['p95_speedup']:.3f}× | {s['p95_speedup']:.3f}× | {s['p95_reduction_pct']:.2f} |")
    lines+=['','## Interpretation, contradictions and limits','',
        '- Indexing gains must use the disabled-certificate baseline. A win against DuckDB alone can come from the execution path. Zero-coverage certificates have no pruning benefit and add build cost; partial/zero tail improvements against DuckDB primarily reflect the execution engine.',
        '- A negative median saving does not prove a workload never amortizes: its mean or recorded cumulative saving can still be positive. Conversely, an extrapolated break-even beyond the recorded horizon is not an observed result. “No break-even observed.” refers to the finite recorded sequence, not a proof about all future workloads.',
        '- Adaptive refresh can help after a shift but can hurt short mixed workloads. Build-inclusive costs and refresh-inclusive timings are necessary; no claim of universal superiority follows.',
        '- Historical synthetic execution comparisons use an index-only 96 KiB budget and an independently charged reader pool, unlike the final NYC session budget. They must not be interpreted as identical memory-accounting configurations.',
        '- Synthetic construction was measured once and each repetition has only eight queries. There is no construction variability estimate or observed long-horizon synthetic amortization. The archived docs copy lacks raw queries, but the original results directory contains them.',
        '- Warm-cache measurements from one Mac; no WSL2 numbers mixed in, no confidence intervals, no cold-storage or physical I/O claim. No new correctness execution was performed; recorded correctness flags and source-summary consistency were checked.',
        '- Summary p50/p95 and NYC repetition medians/totals were verified against raw CSVs. Percentile conventions differ between historical scripts and are preserved explicitly, rather than silently changing the published tail figures.', '',
        '## Reproduce','',
        '```bash','MPLCONFIGDIR=/tmp/certskip-mpl .venv/bin/python -m examples.final_research_analysis --output results/final-research-analysis-reproduction','```','',
        'The script refuses to overwrite an existing directory. PNG and vector PDF charts share the same data. Manifest records input/core hashes, configurations, definitions, missing data and source environments.']
    (root/'REPORT.md').write_text('\n'.join(lines)+'\n')
    poster=['# Verified poster results','', 'Primary Mac, warm cache; final NYC Taxi: 2.965M trips, 60 row groups, five repetitions.','']
    for base in ('disabled','duckdb'):
        r=be(98304,'high','static',base)
        rr=[x for x in breaks if x['stage']=='nyc_final' and x['budget_bytes']==98304 and x['scenario']=='high' and x['variant']=='static' and x['baseline']==base and x['rep']!='mean_sequence']
        poster.append(f"- NYC high coverage, 96 KiB: initial build **{r['build_seconds']*1000:.2f} ms**; estimated mean/median break-even against {base}: **{r['estimated_queries_mean']} / {r['estimated_queries_median']} queries**. First measured crossings: **{[x['first_observed_crossing'] for x in rr]}** (None = not observed).")
    for sc in ('zero','partial','high'):
        c=next(x for x in coverage if x['budget_bytes']==98304 and x['scenario']==sc)
        t=next(x for x in tails if x['budget_bytes']==98304 and x['scenario']==sc and x['variant']=='static' and x['baseline']=='disabled')
        poster.append(f"- {sc}: **{c['certificate_pruning_pct']:.2f}%** certificate pruning, **{c['same_engine_p50_speedup']:.3f}×** same-engine p50 speedup, **{c['p50_reduction_pct']:.2f}%** latency reduction (negative = overhead); **{t['p95_reduction_pct']:.2f}%** same-engine p95 reduction.")
    r=be(98304,'shift','adaptive','duckdb')
    poster.append(f"- NYC shift, 96 KiB: adaptive mean total including initial build and refresh **{r['indexed_total_with_build_seconds']:.3f} s**, versus DuckDB **{r['baseline_total_seconds']:.3f} s** for 400 queries.")
    poster.append(f"- Historical Mac synthetic study: covered execution beats DuckDB in all {len(stable)} size/repetition comparisons (10 MB–1 GB); no-coverage 500 MB/1 GB is slower in all {len(slow)} comparisons. Keep this stage separate from final NYC sessions.")
    hc=[x for x in reps if x['stage']=='nyc_final' and x['budget_bytes']==98304 and x['scenario']=='high' and x['variant']=='static' and x['baseline_type']=='same_engine']
    poster.append(f"- High-coverage indexing gain is consistent: same-engine p50 speedup spans **{min(x['median_speedup'] for x in hc):.3f}–{max(x['median_speedup'] for x in hc):.3f}×** across five repetitions. Partial and zero do not show a consistent p50 indexing gain.")
    poster+=['','Use the vector PDFs for printing. Error bars are observed five-run ranges, not confidence intervals. No exact pruning threshold is established. Partial workload medians are mixture-sensitive; zero-coverage DuckDB speedups are execution-path benefits. Synthetic results are a separate historical execution study. No physical I/O or universal speedup claim.']
    (root/'POSTER_RESULTS.md').write_text('\n'.join(poster)+'\n')


if __name__=='__main__': main()
