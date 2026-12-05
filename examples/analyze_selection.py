"""Aggregate measured CSVs, plot figures, and write a compact results report."""
import argparse
from collections import defaultdict
import csv
import json
from pathlib import Path
from statistics import mean, stdev


def load(path):
    with path.open() as f:
        return list(csv.DictReader(f))


def grouped(rows, keys):
    groups = defaultdict(list)
    for r in rows:
        groups[tuple(r[k] for k in keys)].append(r)
    return groups


def avg(rows, key):
    return mean(float(r[key]) for r in rows)


def write(path, rows):
    if rows:
        with path.open('w', newline='') as f:
            w = csv.DictWriter(f, fieldnames=list(rows[0]))
            w.writeheader()
            w.writerows(rows)


def main(directory):
    import matplotlib
    matplotlib.use('Agg')
    import matplotlib.pyplot as plt
    root = Path(directory)
    manifest = json.loads((root/'manifest.json').read_text())
    q, s, a, refresh = [load(root/name) for name in ('queries.csv','selection.csv','adaptation.csv','refreshes.csv')]
    groups = manifest['scenarios'][0]['groups']
    summary = []
    for (scenario, budget, policy), rows in grouped(q, ('scenario','budget_bytes','policy')).items():
        repeats = list(grouped(rows, ('repetition',)).values())
        times = [avg(rs, 'elapsed_seconds') for rs in repeats]
        summary.append(dict(scenario=scenario, budget_bytes=int(budget), policy=policy,
            pruning_pct=100*avg(rows,'row_groups_skipped')/groups,
            mean_bytes_avoided=avg(rows,'estimated_bytes_skipped'), index_bytes=avg(rows,'index_bytes'),
            query_ms=1000*mean(times), query_ms_sd_across_repeats=1000*stdev(times),
            pruning_ms=1000*avg(rows,'pruning_seconds'), native_read_ms=1000*avg(rows,'read_seconds'),
            redundant_eval_fraction=mean(float(r.get('redundant_eval_fraction',0)) for r in rows)))
    write(root/'query_summary.csv', summary)
    blocks=[]
    for (scenario,rep,policy,block),rows in grouped(a,('scenario','repetition','policy','block')).items():
        blocks.append(dict(scenario=scenario,repetition=int(rep),policy=policy,block=int(block),
            end_query=int(block)*20,pruning_pct=100*avg(rows,'row_groups_skipped')/groups,
            bytes_avoided=avg(rows,'estimated_bytes_skipped'),
            total_wall_seconds=sum(float(r['wall_seconds']) for r in rows),
            refresh_seconds=sum(float(r['refresh_seconds']) for r in rows)))
    write(root/'adaptation_blocks.csv', blocks)
    recovery=[]
    for (scenario,rep),rows in grouped(a,('scenario','repetition')).items():
        b = [r for r in blocks if r['scenario']==scenario and r['repetition']==int(rep) and r['policy']=='adaptive']
        baseline=mean(r['pruning_pct'] for r in b if 6<=r['block']<=10)
        values={r['block']:r['pruning_pct'] for r in b}
        recovered = next((k for k in range(11,20) if values[k]>=.9*baseline and values[k+1]>=.9*baseline),None) if baseline else None
        static=[r for r in rows if r['policy']=='static']
        adaptive=[r for r in rows if r['policy']=='adaptive']
        refresh_rep=[r for r in refresh if r['scenario']==scenario and r['repetition']==rep]
        recovery.append(dict(scenario=scenario,repetition=int(rep), baseline_pruning_pct=baseline,
            recovery_queries=(recovered*20-200) if recovered else '',
            recovery_confirmation_queries=((recovered+1)*20-200) if recovered else '',
            static_wall_seconds=sum(float(r['wall_seconds']) for r in static),
            adaptive_wall_seconds=sum(float(r['wall_seconds']) for r in adaptive),
            refresh_seconds=sum(float(r['refresh_seconds']) for r in adaptive),
            replacements_added=sum(int(r['added']) for r in refresh_rep),
            replacements_removed=sum(int(r['removed']) for r in refresh_rep),
            incremental_bytes_avoided=sum(float(r['estimated_bytes_skipped']) for r in adaptive)-sum(float(r['estimated_bytes_skipped']) for r in static)))
    write(root/'recovery.csv', recovery)
    scenarios=['high_overlap','low_overlap','random']
    fig,axes=plt.subplots(1,3,figsize=(14,4),constrained_layout=True)
    for ax,scenario in zip(axes,scenarios):
        for policy in ('greedy','independent','ordinary'):
            rs=sorted([r for r in summary if r['scenario']==scenario and r['policy']==policy],key=lambda r:r['budget_bytes'])
            ax.plot([r['budget_bytes']/1024 for r in rs],[r['pruning_pct'] for r in rs],'--x' if policy=='independent' else '-o',label=policy)
        ax.set(title=scenario,xlabel='Resident index budget (KiB)',ylabel='Row groups pruned (%)',ylim=(-2,85))
        ax.grid(alpha=.2); ax.legend()
    fig.savefig(root/'memory_efficiency.png',dpi=160); plt.close(fig)
    fig,axes=plt.subplots(1,3,figsize=(14,4),constrained_layout=True)
    for ax,scenario in zip(axes,scenarios):
        for policy in ('greedy','independent'):
            rs=sorted([r for r in summary if r['scenario']==scenario and r['policy']==policy],key=lambda r:r['budget_bytes'])
            ax.plot([r['budget_bytes']/1024 for r in rs],[r['index_bytes']/1024 for r in rs],
                    '-o' if policy=='greedy' else '--x',label=policy)
        ax.set(title=scenario,xlabel='Budget (KiB)',ylabel='Actual resident index (KiB)',ylim=(0,None))
        ax.grid(alpha=.2); ax.legend()
    fig.savefig(root/'memory_consumption.png',dpi=160); plt.close(fig)
    fig,axes=plt.subplots(1,3,figsize=(14,4),constrained_layout=True)
    for ax,scenario in zip(axes,scenarios):
        for policy in ('greedy','independent'):
            rs=sorted([(int(b),v) for (sc,b,p),v in grouped(s,('scenario','budget_bytes','policy')).items() if sc==scenario and p==policy])
            ax.plot([b/1024 for b,v in rs],[100*avg(v,'redundant_fraction') for b,v in rs],'-o',label=policy)
        ax.set(title=scenario,xlabel='Budget (KiB)',ylabel='Redundant training benefit (%)',ylim=(-2,75))
        ax.grid(alpha=.2); ax.legend()
    fig.savefig(root/'greedy_redundancy.png',dpi=160); plt.close(fig)
    fig,axes=plt.subplots(1,3,figsize=(14,4),constrained_layout=True)
    for ax,scenario in zip(axes,scenarios):
        for policy in ('static','adaptive'):
            means=[mean(r['pruning_pct'] for r in blocks if r['scenario']==scenario and r['policy']==policy and r['block']==b) for b in range(1,21)]
            ax.plot(range(20,401,20),means,'-o',label=policy)
        ax.axvline(200,color='black',linestyle='--',alpha=.5)
        ax.set(title=scenario,xlabel='Query number (20-query bins)',ylabel='Row groups pruned (%)',ylim=(-2,85))
        ax.grid(alpha=.2); ax.legend()
    fig.savefig(root/'adaptation.png',dpi=160); plt.close(fig)
    fig,axes=plt.subplots(1,3,figsize=(15,4),constrained_layout=True)
    for policy in ('greedy','independent'):
        rs=[r for r in s if r['policy']==policy]
        axes[0].plot(range(3),[1000*avg([r for r in rs if r['scenario']==sc],'selection_seconds') for sc in scenarios],'-o',label=policy)
    axes[0].set(xticks=range(3),xticklabels=scenarios,ylabel='Selection + packing (ms)',title='Mean across budgets and repeats'); axes[0].legend()
    for policy in ('greedy','independent','ordinary'):
        axes[1].plot(range(3),[mean(r['query_ms'] for r in summary if r['scenario']==sc and r['policy']==policy) for sc in scenarios],'-o',label=policy)
    axes[1].set(xticks=range(3),xticklabels=scenarios,ylabel='Query latency (ms)',title='Mean across budgets and repeats'); axes[1].legend()
    for policy,key in [('static','static_wall_seconds'),('adaptive, incl. refresh','adaptive_wall_seconds'),('refresh only','refresh_seconds')]:
        axes[2].plot(range(3),[mean(r[key] for r in recovery if r['scenario']==sc) for sc in scenarios],'-o',label=policy)
    axes[2].set(xticks=range(3),xticklabels=scenarios,ylabel='400-query total (s)',title='Online cost, mean of three repeats'); axes[2].legend()
    axes[1].set_ylim(bottom=0)
    for ax in axes: ax.grid(alpha=.2); ax.tick_params(axis='x',labelrotation=15)
    fig.savefig(root/'overhead.png',dpi=160); plt.close(fig)
    lines=['# Measured experiment results','',f"Completed in {manifest['seconds']/60:.2f} minutes; {len(q)+len(a):,} timed query executions verified against native DuckDB row multisets.",'',
           '## Selector comparison','', '| Scenario | Budget bytes | Greedy pruning % | Independent pruning % | Greedy ms | Independent ms |', '|---|---:|---:|---:|---:|---:|']
    for sc in scenarios:
        for budget in sorted({r['budget_bytes'] for r in summary if r['scenario']==sc}):
            x={r['policy']:r for r in summary if r['scenario']==sc and r['budget_bytes']==budget}
            g,i=x['greedy'],x['independent']
            lines.append(f"| {sc} | {budget} | {g['pruning_pct']:.2f} | {i['pruning_pct']:.2f} | {g['query_ms']:.2f} | {i['query_ms']:.2f} |")
    lines += ['', '## Online adaptation','', '| Scenario | Static total s | Adaptive total s | Refresh s | Recovery queries (each repetition) |', '|---|---:|---:|---:|---|']
    for sc in scenarios:
        rs=[r for r in recovery if r['scenario']==sc]
        lines.append(f"| {sc} | {mean(r['static_wall_seconds'] for r in rs):.3f} | {mean(r['adaptive_wall_seconds'] for r in rs):.3f} | {mean(r['refresh_seconds'] for r in rs):.3f} | {', '.join(str(r['recovery_queries']) or 'N/A' for r in rs)} |")
    lines += ['', 'Recovery is the end of the first post-shift 20-query bin reaching 90% of the adaptive pre-shift mean over queries 101–200, sustained in the next bin. Confirmation requires another 20 queries. Zero pre-shift pruning has no meaningful recovery target.', '', '## Small exact comparison','']
    for (sc,),rs in grouped(load(root/'optimal.csv'),('scenario',)).items():
        lines.append(f"- {sc}: {rs[0]['candidates']} actual verified proofs; greedy/optimal {avg(rs,'quality'):.4f}; greedy {1000*avg(rs,'greedy_seconds'):.3f} ms; exhaustive {1000*avg(rs,'optimal_seconds'):.3f} ms.")
    (root/'RESULTS.md').write_text('\n'.join(lines)+'\n')
    print('\n'.join(lines))


if __name__=='__main__':
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('directory',nargs='?',default='results/selection-study')
    main(p.parse_args().directory)
