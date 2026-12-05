"""Summarize every optimization-study cell; no filtering by performance outcome."""
import argparse
from collections import defaultdict
import csv
import json
from pathlib import Path
from statistics import mean, stdev


def load(root,name):
    with (root/name).open() as f:return list(csv.DictReader(f))


def group(rows,keys):
    out=defaultdict(list)
    for r in rows:out[tuple(r[k] for k in keys)].append(r)
    return out


def avg(rows,key):return mean(float(r[key]) for r in rows)


def save(root,name,rows):
    with (root/name).open('w',newline='') as f:
        w=csv.DictWriter(f,fieldnames=list(rows[0]));w.writeheader();w.writerows(rows)


def main(root):
    import matplotlib
    matplotlib.use('Agg')
    import matplotlib.pyplot as plt
    root=Path(root)
    sq=load(root,'selector_queries.csv');exact=load(root,'exact.csv');lookup=load(root,'lookup.csv')
    adaptive=load(root,'adaptive.csv');builds=load(root,'builds.csv');decisions=load(root,'decisions.csv')
    native=load(root,'native_reference.csv') if (root/'native_reference.csv').exists() else []
    assert all(r['correct']=='True' and int(r['resident_bytes'])<=int(r['budget_bytes']) for r in native)
    assert all(r['correct']=='True' for r in sq+lookup+adaptive)
    assert all(int(r['row_groups_read'])+int(r['row_groups_skipped'])==100 for r in sq+lookup+adaptive)
    assert all(float(r['resident_bytes'])<=float(r['budget_bytes']) for r in adaptive)
    assert all(float(r['index_bytes'])<=float(r['budget_bytes']) for r in sq+lookup)
    assert all(int(r['latest_observation'])==int(r['before_query'])-1 for r in decisions)
    from certskip.candidates import generate_candidates
    from certskip.engine import Workload
    from certskip.predicates import Region
    diagnostics=[]
    for r in load(root,'candidate_pools.csv'):
        w=Workload()
        for query,frequency in json.loads(r['training_queries']):w.observe(Region.from_dict(query),frequency)
        candidates=generate_candidates(w,48,r['strategy'])
        qs=w.snapshot();total=sum(f for _,f in qs)
        diagnostics.append({k:r[k] for k in ('rows','seed','mode','strategy','candidate_regions','verified_proofs','verified_regions','nonnested_overlap_pairs','all_pool_redundancy')})
        diagnostics[-1].update(training_distinct=len(qs),exact_training_regions_retained=sum(q in candidates for q,_ in qs),
            training_regions_not_covered=sum(not any(c.covers(q) for c in candidates) for q,_ in qs),
            max_single_candidate_frequency_fraction=max((sum(f for q,f in qs if c.covers(q))/total for c in candidates),default=0))
    save(root,'generator_diagnostics.csv',diagnostics)
    selector=[]
    keys=['rows','seed','mode','strategy','budget_bytes']
    for key,rs in group(sq,keys).items():
        variants=group(rs,['policy'])
        g,i=variants['greedy',],variants['independent',]
        selector.append(dict(zip(keys,key),greedy_pruning_pct=avg(g,'row_groups_skipped'),
            independent_pruning_pct=avg(i,'row_groups_skipped'),
            delta_pruning_pp=avg(g,'row_groups_skipped')-avg(i,'row_groups_skipped'),
            greedy_bytes=avg(g,'estimated_bytes_skipped'),independent_bytes=avg(i,'estimated_bytes_skipped'),
            delta_bytes=avg(g,'estimated_bytes_skipped')-avg(i,'estimated_bytes_skipped'),
            greedy_training_bytes=avg(g,'train_unique_bytes'),independent_training_bytes=avg(i,'train_unique_bytes'),
            greedy_redundancy=avg(g,'train_redundancy'),independent_redundancy=avg(i,'train_redundancy'),
            greedy_selection_ms=1000*avg(g,'selection_seconds'),independent_selection_ms=1000*avg(i,'selection_seconds')))
    save(root,'selector_summary.csv',selector)
    split=[]
    for key,rs in group(sq,keys+['evaluation_kind','policy']).items():
        split.append(dict(zip(keys+['evaluation_kind','policy'],key),pruning_pct=avg(rs,'row_groups_skipped'),
                          estimated_bytes_avoided=avg(rs,'estimated_bytes_skipped'),query_ms=1000*avg(rs,'elapsed_seconds')))
    save(root,'evaluation_split.csv',split)
    look=[]
    keys=['rows','seed','budget_bytes','read_mode','policy']
    for key,rs in group(lookup,keys).items():
        reps=[avg(v,'wall_seconds') for v in group(rs,['repetition']).values()]
        look.append(dict(zip(keys,key),query_ms=1000*mean(reps),query_ms_sd=1000*stdev(reps),
            pruning_ms=1000*avg(rs,'pruning_seconds'),native_read_ms=1000*avg(rs,'read_seconds'),
            pruning_pct=avg(rs,'row_groups_skipped'),index_bytes=avg(rs,'index_bytes')))
    save(root,'lookup_summary.csv',look)
    totals=[];blocks=[]
    casekeys=['rows','seed','budget_bytes','mode','repetition','policy']
    for key,rs in group(adaptive,casekeys).items():
        meta=dict(zip(casekeys,key))
        br=[b for b in builds if all(b[k]==meta[k] for k in casekeys)]
        dr=[d for d in decisions if all(d[k]==meta[k] for k in casekeys)]
        block_values={int(b):avg(v,'row_groups_skipped') for (b,),v in group(rs,['block']).items()}
        baseline=mean(block_values[b] for b in range(6,11))
        recovered=next((b*20-200 for b in range(11,20) if block_values[b]>=.9*baseline and block_values[b+1]>=.9*baseline),None) if baseline else None
        totals.append(dict(**meta,wall_seconds=sum(float(r['wall_seconds']) for r in rs),
            refresh_seconds=sum(float(r['refresh_seconds']) for r in rs),
            initial_build_seconds=sum(float(b['total_seconds']) for b in br if b['before_query']=='0'),
            refreshes=sum(b['before_query']!='0' for b in br),skipped_refreshes=sum(d['refreshed']=='False' for d in dr),
            pairs_verified=sum(int(b['pairs_verified']) for b in br if b['before_query']!='0'),
            pairs_reused=sum(int(b['pairs_reused']) for b in br if b['before_query']!='0'),
            added=sum(int(b['added']) for b in br if b['before_query']!='0'),
            removed=sum(int(b['removed']) for b in br if b['before_query']!='0'),
            resident_peak=max(int(r['resident_bytes']) for r in rs),
            charged_peak=max(int(r['resident_bytes']) for r in rs)+(512 if meta['policy'] in ('prepared','cache_only','lookup_only','cache_lookup','full') else 0),
            pruning_pct=avg(rs,'row_groups_skipped'),post_shift_pruning_pct=avg(rs[200:],'row_groups_skipped'),
            recovery_queries=recovered if recovered is not None else '',
            estimated_bytes_avoided=sum(int(r['estimated_bytes_skipped']) for r in rs)))
        for (b,),v in group(rs,['block']).items():
            blocks.append(dict(**meta,block=int(b),end_query=int(b)*20,pruning_pct=avg(v,'row_groups_skipped'),
                               wall_seconds=sum(float(r['wall_seconds']) for r in v)))
    save(root,'adaptive_totals.csv',totals);save(root,'adaptive_blocks.csv',blocks)
    summaries=[]
    for key,rs in group(totals,casekeys[:-2]+['policy']).items():
        meta=dict(zip(casekeys[:-2]+['policy'],key))
        summaries.append(dict(**meta,wall_seconds=avg(rs,'wall_seconds'),wall_sd=stdev(float(r['wall_seconds']) for r in rs),
            refresh_seconds=avg(rs,'refresh_seconds'),refreshes=avg(rs,'refreshes'),
            skipped_refreshes=avg(rs,'skipped_refreshes'),pruning_pct=avg(rs,'pruning_pct'),
            post_shift_pruning_pct=avg(rs,'post_shift_pruning_pct'),resident_peak=max(r['resident_peak'] for r in rs),
            charged_peak=max(r['charged_peak'] for r in rs),
            recovery_queries=','.join(str(r['recovery_queries']) or 'NA' for r in rs)))
    save(root,'adaptive_summary.csv',summaries)
    wins=sum(r['delta_bytes']>1e-6 for r in selector);losses=sum(r['delta_bytes'] < -1e-6 for r in selector)
    lines=['# Optimization measurements','',f"{len(sq)+len(lookup)+len(adaptive)+len(native):,} timed query results verified; every measured index/state fits its stated budget.",'',
        f"Selector cells: {len(selector)}; greedy wins {wins}, ties {len(selector)-wins-losses}, losses {losses} on held-out estimated bytes avoided.",
        '', '| Size | Data | Generator | Mean greedy minus independent pruning (pp) | Wins / ties / losses |', '|---|---|---|---:|---|']
    for key,rs in group(selector,['rows','mode','strategy']).items():
        win=sum(r['delta_bytes']>1e-6 for r in rs);loss=sum(r['delta_bytes'] < -1e-6 for r in rs)
        lines.append(f"| {' | '.join(key)} | {avg(rs,'delta_pruning_pp'):.3f} | {win}/{len(rs)-win-loss}/{loss} |")
    instances=list(group(exact,['instance']).values())
    lines+=['',f"Exact comparison: {len(instances)} distinct 18-proof instances, each repeated three times.",
            f"Greedy quality mean/min: {avg(exact,'greedy_quality'):.4f}/{min(float(r['greedy_quality']) for r in exact):.4f}; independent mean/min: {avg(exact,'independent_quality'):.4f}/{min(float(r['independent_quality']) for r in exact):.4f}.",
            '', '## All adaptive cells (mean of three repetitions)', '', '| Rows | Seed | Budget | Data | Variant | Total s | Refresh s | Post-shift pruning % |', '|---:|---:|---:|---|---|---:|---:|---:|']
    for r in summaries:
        lines.append(f"| {r['rows']} | {r['seed']} | {r['budget_bytes']} | {r['mode']} | {r['policy']} | {r['wall_seconds']:.3f} | {r['refresh_seconds']:.3f} | {r['post_shift_pruning_pct']:.2f} |")
    (root/'RESULTS.md').write_text('\n'.join(lines)+'\n')
    sizes=sorted({int(r['rows']) for r in selector})
    fig,axes=plt.subplots(2,2,figsize=(12,8),constrained_layout=True)
    for row,size in enumerate(sizes):
        for col,mode in enumerate(('correlated','independent')):
            ax=axes[row,col]
            for strategy in ('queries','merged'):
                rs=[r for r in selector if int(r['rows'])==size and r['mode']==mode and r['strategy']==strategy]
                budgets=sorted({int(r['budget_bytes']) for r in rs})
                means=[mean(r['delta_pruning_pp'] for r in rs if int(r['budget_bytes'])==b) for b in budgets]
                lows=[min(r['delta_pruning_pp'] for r in rs if int(r['budget_bytes'])==b) for b in budgets]
                highs=[max(r['delta_pruning_pp'] for r in rs if int(r['budget_bytes'])==b) for b in budgets]
                x=[b/1024 for b in budgets]
                ax.plot(x,means,'-o',label=strategy);ax.fill_between(x,lows,highs,alpha=.15)
            ax.axhline(0,color='black',linewidth=.7);ax.set(title=f'{size:,} rows, {mode}',xlabel='Budget (KiB)',ylabel='Greedy − independent pruning (pp)')
            ax.legend();ax.grid(alpha=.2)
    fig.savefig(root/'selector_diversity.png',dpi=160);plt.close(fig)
    fig,axes=plt.subplots(1,2,figsize=(12,4),constrained_layout=True)
    for name in ('greedy','independent'):
        xs=[int(rs[0]['instance']) for rs in instances]
        axes[0].plot(xs,[avg(rs,name+'_quality') for rs in instances],'-o',label=name)
        axes[1].plot(xs,[1000*avg(rs,name+'_seconds') for rs in instances],'-o',label=name)
    axes[1].plot(xs,[1000*avg(rs,'optimal_seconds') for rs in instances],'-o',label='exhaustive')
    axes[0].set(xlabel='Instance ID',ylabel='Benefit / exact optimum',ylim=(0,1.05));axes[1].set(xlabel='Instance ID',ylabel='Computation time (ms)',yscale='log')
    for ax in axes:ax.legend();ax.grid(alpha=.2)
    fig.savefig(root/'exact_quality.png',dpi=160);plt.close(fig)
    fig,axes=plt.subplots(1,2,figsize=(12,4),constrained_layout=True)
    for ax,mode in zip(axes,('cached','cache_bypass_requested')):
        for policy in sorted({r['policy'] for r in look}):
            values=[]
            for size in sizes:
                rs=[r for r in look if r['read_mode']==mode and int(r['rows'])==size and r['policy']==policy]
                values.append(avg(rs,'query_ms') if rs else float('nan'))
            ax.plot(sizes,values,'-o',label=policy)
        ax.set(title=mode,xlabel='Rows',ylabel='Query wall time (ms)',ylim=(0,None));ax.legend();ax.grid(alpha=.2)
    fig.savefig(root/'lookup_latency.png',dpi=160);plt.close(fig)
    primary_seed=adaptive[0]['seed']
    primary_budget=str(max(int(r['budget_bytes']) for r in adaptive))
    primary=[r for r in summaries if int(r['rows'])==max(sizes) and r['seed']==primary_seed and r['budget_bytes']==primary_budget and r['mode']=='correlated']
    policies=['ordinary','original_static','original_periodic','prepared','cache_only','lookup_only','cache_lookup','full']
    primary=sorted(primary,key=lambda r:policies.index(r['policy']))
    fig,axes=plt.subplots(1,2,figsize=(14,5),constrained_layout=True)
    x=range(len(primary))
    axes[0].bar(x,[r['wall_seconds']-r['refresh_seconds'] for r in primary],label='Queries + bookkeeping')
    axes[0].bar(x,[r['refresh_seconds'] for r in primary],bottom=[r['wall_seconds']-r['refresh_seconds'] for r in primary],label='Refresh')
    axes[0].errorbar(list(x),[r['wall_seconds'] for r in primary],yerr=[r['wall_sd'] for r in primary],fmt='none',color='black',capsize=3)
    axes[0].set(xticks=list(x),xticklabels=[r['policy'] for r in primary],ylabel='400-query wall time (s)',title='Primary-cell ablations');axes[0].tick_params(axis='x',labelrotation=40);axes[0].legend()
    for policy in ('original_static','original_periodic','cache_lookup','full'):
        rs=[r for r in blocks if int(r['rows'])==max(sizes) and r['seed']==primary_seed and r['budget_bytes']==primary_budget and r['mode']=='correlated' and r['policy']==policy]
        axes[1].plot(range(20,401,20),[avg([r for r in rs if r['block']==b],'pruning_pct') for b in range(1,21)],'-o',label=policy)
    axes[1].axvline(200,color='black',linestyle='--');axes[1].set(xlabel='Completed queries',ylabel='Pruning (%)',title='Causal adaptation, 20-query bins');axes[1].legend()
    fig.savefig(root/'adaptive_ablations.png',dpi=160);plt.close(fig)
    fig,ax=plt.subplots(figsize=(12,5),constrained_layout=True)
    labels=[];ratios=[]
    for key,rs in group(summaries,['rows','seed','budget_bytes','mode']).items():
        by={r['policy']:r for r in rs};labels.append('/'.join(key));ratios.append(by['original_periodic']['wall_seconds']/by['full']['wall_seconds'])
    ax.bar(range(len(labels)),ratios);ax.axhline(1,color='black',linestyle='--');ax.set(xticks=range(len(labels)),xticklabels=labels,ylabel='Original periodic time / full optimized time',title='Every adaptive case; above 1 means faster')
    ax.tick_params(axis='x',labelrotation=45)
    fig.savefig(root/'adaptive_grid.png',dpi=160);plt.close(fig)
    if native:
        ns=[]
        for key,rs in group(native,['experiment','rows','seed','budget_bytes','policy']).items():
            reps=list(group(rs,['repetition']).values())
            values=[sum(float(r['wall_seconds']) for r in rep) if key[0]=='adaptive' else 1000*avg(rep,'wall_seconds') for rep in reps]
            ns.append(dict(zip(['experiment','rows','seed','budget_bytes','policy'],key),
                           value=mean(values),sd=stdev(values),unit='stream_seconds' if key[0]=='adaptive' else 'query_ms'))
        save(root,'native_summary.csv',ns)
        fig,axes=plt.subplots(1,2,figsize=(13,5),constrained_layout=True)
        for policy in sorted({r['policy'] for r in ns if r['experiment']=='lookup'}):
            axes[0].plot(sizes,[avg([r for r in ns if r['experiment']=='lookup' and int(r['rows'])==size and r['policy']==policy],'value') for size in sizes],'-o',label=policy)
        axes[0].set(xlabel='Rows',ylabel='Query wall time (ms)',title='Interleaved native DuckDB control',ylim=(0,None));axes[0].legend()
        ars=[r for r in ns if r['experiment']=='adaptive']
        axes[1].bar(range(len(ars)),[r['value'] for r in ars],yerr=[r['sd'] for r in ars],capsize=3)
        axes[1].set(xticks=range(len(ars)),xticklabels=[r['policy'] for r in ars],ylabel='400-query wall time (s)',title='Primary-cell native control')
        axes[1].tick_params(axis='x',labelrotation=25)
        fig.savefig(root/'native_control.png',dpi=160);plt.close(fig)
    (root/'validation.json').write_text(json.dumps(dict(timed_results=len(sq)+len(lookup)+len(adaptive)+len(native),
        selector_queries=len(sq),lookup_queries=len(lookup),adaptive_queries=len(adaptive),native_queries=len(native),
        exact_instances=len(instances),all_correct=True,all_budgets_pass=True,all_group_counts_pass=True,
        causal_history_asserted=True,selector_wins=wins,selector_losses=losses,selector_ties=len(selector)-wins-losses),indent=2))
    print('\n'.join(lines[:18]));print('Saved all summaries and plots to',root)


if __name__=='__main__':
    p=argparse.ArgumentParser(description=__doc__);p.add_argument('directory',nargs='?',default='results/optimization-study')
    main(p.parse_args().directory)
