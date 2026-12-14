"""Tables, graphs and aggregate CSVs from a comparative.run output directory.

Usage: .venv/bin/python -m comparative.analyze <run dir> [--out comparative/results]
Every number is computed from queries.csv / builds.csv; nothing is estimated.
"""
import argparse
import csv
import json
import math
from collections import defaultdict
from pathlib import Path
from statistics import mean

import numpy as np

ORDER = ['minmax', 'bloom', 'grid', 'adaptive_grid', 'cert_independent', 'cert_static', 'cert_adaptive',
         'duckdb', 'cert_static_e2e', 'cert_adaptive_e2e']
LABEL = {'minmax': 'Min/max zone maps', 'bloom': 'Composite Bloom', 'grid': 'Grid occupancy',
         'adaptive_grid': 'Adaptive grid (re-tuned)', 'cert_independent': 'Workload-indep. certificates',
         'cert_static': 'Static CertSkip', 'cert_adaptive': 'Adaptive CertSkip (no bypass)',
         'duckdb': 'Native DuckDB', 'cert_static_e2e': 'Static CertSkip + bypass',
         'cert_adaptive_e2e': 'Adaptive CertSkip (all defaults)'}
COLOR = {'minmax': '#8c8c8c', 'bloom': '#e6a118', 'grid': '#2f7ed8', 'adaptive_grid': '#7cb5ec',
         'cert_independent': '#a05fb4', 'cert_static': '#2ca02c', 'cert_adaptive': '#d62728',
         'duckdb': '#000000', 'cert_static_e2e': '#98df8a', 'cert_adaptive_e2e': '#ff9896'}
WORKLOADS = ['high_overlap', 'low_overlap', 'independent_random', 'equality', 'multi_range',
             'nyc_rare', 'nyc_frequent', 'nyc_mixed', 'nyc_range']


def load(path):
    with open(path) as f:
        return list(csv.DictReader(f))


def num(r, k):
    v = r.get(k, '')
    return float(v) if v not in ('', None) else None


def pct(values, q):
    v = sorted(values)
    if not v:
        return None
    return float(np.percentile(v, q, method='linear'))


def summarize(rows, builds):
    """One row per (stage, workload, budget, variant)."""
    by = defaultdict(list)
    for r in rows:
        if r['kind'] == 'query':
            by[r['stage'], r['workload'], int(r['budget_kib']), r['variant']].append(r)
    bmap = {(b['stage'], b['workload'], int(b['budget_kib']), b['variant']): b for b in builds}
    build_rows = defaultdict(list)
    refresh_rows = defaultdict(list)
    for r in rows:
        key = (r['stage'], r['workload'], int(r['budget_kib']), r['variant'])
        if r['kind'] == 'build':
            build_rows[key].append(r)
        if r['kind'] == 'refresh':
            refresh_rows[key].append(r)
    out = []
    for key, rs in by.items():
        stage, wl, kib, v = key
        walls = [float(r['wall_s']) * 1e3 for r in rs]
        reps = sorted({int(r['rep']) for r in rs})
        g = [r for r in rs if r.get('groups')]
        prune = [int(r['skipped']) / int(r['groups']) for r in g]
        extra = [(int(r['skipped']) - int(r['stats_skipped'])) / int(r['groups']) for r in g if r.get('stats_skipped')]
        refresh = sum(float(r['refresh_s']) for r in rs if r.get('refresh_s')) + \
            sum(float(r['refresh_s']) for r in refresh_rows.get(key, []))
        b = bmap.get(key)
        if v in ('cert_adaptive', 'cert_adaptive_e2e'):
            br = build_rows.get(key, [])
            build_s = mean(float(r['wall_s']) for r in br) if br else None
            idx = max((float(r['index_bytes']) for r in rs if r.get('index_bytes')), default=None)
            charged = max((float(r['charged_bytes']) for r in rs if r.get('charged_bytes')), default=None)
        elif v == 'cert_static_e2e':
            b = bmap.get((stage, wl, kib, 'cert_static'))
            build_s, idx, charged = (float(b['build_s']), float(b['index_bytes']), float(b['index_bytes'])) if b else (None,) * 3
        elif v in ('duckdb', 'minmax'):
            build_s, idx, charged = 0.0, 0.0, 0.0
        elif v == 'adaptive_grid':
            b = bmap.get((stage, wl, kib, 'grid'))
            build_s = float(b['build_s']) + float(b['tune_s']) if b else None
            idx = max((float(r['index_bytes']) for r in refresh_rows.get(key, [])), default=float(b['index_bytes']) if b else None)
            charged = idx
        else:
            build_s = float(b['build_s']) + (float(b['tune_s']) if v == 'grid' else 0.0) if b else None
            idx = charged = float(b['index_bytes']) if b else None
        support = defaultdict(int)
        for r in rs:
            if r.get('support'):
                support[r['support']] += 1
        paths = defaultdict(int)
        for r in rs:
            paths[r.get('exec_path', '') + (':' + r['path_reason'] if r.get('path_reason') else '')] += 1
        out.append(dict(
            stage=stage, workload=wl, dataset=rs[0]['dataset'], budget_kib=kib, variant=v, samples=len(rs), repeats=len(reps),
            pruning_pct=100 * mean(prune) if prune else None,
            additional_pruning_pct=100 * mean(extra) if extra else None,
            surviving_groups=mean(int(r['groups']) - int(r['skipped']) for r in g) if g else None,
            bytes_avoided_mean=mean(float(r['bytes_avoided']) for r in g) if g else None,
            p50_ms=pct(walls, 50), p95_ms=pct(walls, 95), p99_ms=pct(walls, 99) if len(walls) >= 100 else None,
            mean_ms=mean(walls), lookup_ms=mean(float(r['lookup_s']) * 1e3 for r in rs if r.get('lookup_s')) if any(r.get('lookup_s') for r in rs) else None,
            query_runtime_s=sum(walls) / 1e3 / len(reps), refresh_s=refresh / len(reps),
            refreshes=sum(1 for r in rs if r.get('refresh_s') and float(r['refresh_s']) > 0) / len(reps)
            + len(refresh_rows.get(key, [])) / len(reps),
            build_s=build_s, index_bytes=idx, charged_bytes=charged,
            mismatches=sum(1 for r in rs if r['correct'] != 'True'),
            wrong_skips=sum(int(r['wrong_skips']) for r in rs if r.get('wrong_skips')),
            budget_violation=bool(charged and charged > kib * 1024),
            budget_violating_queries=sum(1 for r in rs if r.get('budget_violation') == 'True'),
            bloom_support=json.dumps(dict(support)) if support else '',
            exec_paths=json.dumps(dict(paths))))
    out.sort(key=lambda r: (r['stage'], r['workload'], r['budget_kib'], ORDER.index(r['variant'])))
    return out


def fmt(v, d=1):
    if v is None or (isinstance(v, float) and math.isnan(v)):
        return '—'
    if isinstance(v, float):
        return f'{v:,.{d}f}'
    return f'{v:,}' if isinstance(v, int) else str(v)


def table(headers, rows):
    lines = ['| ' + ' | '.join(headers) + ' |', '|' + '|'.join('---' for _ in headers) + '|']
    lines += ['| ' + ' | '.join(str(c) for c in r) + ' |' for r in rows]
    return '\n'.join(lines)


def get(summary, stage, wl, kib, v):
    for r in summary:
        if (r['stage'], r['workload'], r['budget_kib'], r['variant']) == (stage, wl, kib, v):
            return r
    return None


def recovery(blocks, pre_from=5, pre_to=10):
    """Same rule as analyze_adaptive_rerun: first post-shift block >= 90% of the pre-shift
    mean (blocks 6-10, queries 101-200) and again in the next block."""
    target = .9 * mean(blocks[pre_from:pre_to])
    if target <= 0:
        return None
    for i in range(11, 20):
        if blocks[i - 1] >= target and blocks[i] >= target:
            return i * 20 - 200
    return None


def shift_metrics(rows, kib):
    out = {}
    q = [r for r in rows if r['stage'] == 'shift' and int(r['budget_kib']) == kib and r['kind'] == 'query']
    variants = sorted({r['variant'] for r in q}, key=ORDER.index)
    for v in variants:
        rs = [r for r in q if r['variant'] == v]
        reps = sorted({int(r['rep']) for r in rs})
        per = []
        for rep in reps:
            s = sorted((r for r in rs if int(r['rep']) == rep), key=lambda r: int(r['query']))
            if v == 'duckdb' or not s[0].get('groups'):
                per.append(dict(total=sum(float(r['wall_s']) for r in s)))
                continue
            p = [int(r['skipped']) / int(r['groups']) for r in s]
            blocks = [mean(p[i:i + 20]) for i in range(0, 400, 20)]
            refresh = [float(r['refresh_s']) for r in s if r.get('refresh_s') and float(r['refresh_s']) > 0]
            extra = [r for r in rows if r['stage'] == 'shift' and int(r['budget_kib']) == kib and r['variant'] == v
                     and r['kind'] == 'refresh' and int(r['rep']) == rep]
            per.append(dict(pre=100 * mean(p[100:200]), immediate=100 * mean(p[200:220]), post=100 * mean(p[200:]),
                            recovery=recovery(blocks), refreshes=len(refresh) + len(extra),
                            refresh_s=sum(refresh) + sum(float(r['wall_s']) for r in extra),
                            total=sum(float(r['wall_s']) for r in s) + sum(float(r['wall_s']) for r in extra),
                            blocks=blocks))
        out[v] = per
    return out


def main():
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument('run', type=Path)
    ap.add_argument('--out', type=Path, default=Path('comparative/results'))
    args = ap.parse_args()
    out = args.out
    out.mkdir(parents=True, exist_ok=True)
    rows, builds = load(args.run / 'queries.csv'), load(args.run / 'builds.csv')
    manifest = json.loads((args.run / 'manifest.json').read_text())
    summary = summarize(rows, builds)
    with (out / 'summary.csv').open('w', newline='') as f:
        w = csv.DictWriter(f, fieldnames=list(summary[0]))
        w.writeheader()
        w.writerows(summary)
    md = []
    kib = manifest.get('primary_kib', 96)

    # Table 1 — main comparison (per headline workload, primary budget)
    t1 = []
    for wl in ('high_overlap', 'nyc_rare'):
        for v in ORDER:
            r = get(summary, 'main', wl, kib, v)
            if not r:
                continue
            t1.append([wl, LABEL[v], fmt(r['index_bytes'], 0), fmt(r['pruning_pct']), fmt(r['additional_pruning_pct']),
                       fmt(r['p50_ms'], 2), fmt(r['p95_ms'], 2), fmt(r['build_s'], 3),
                       f"{r['mismatches']} mismatches / {r['wrong_skips']} wrong skips"])
    md.append('### Table 1 — Main comparison (%d KiB)\n\n' % kib + table(
        ['Workload', 'Baseline', 'Actual index bytes', 'Row groups skipped %', 'Additional beyond min/max %',
         'P50 ms', 'P95 ms', 'Build s', 'Correctness'], t1))

    # Table 2 — memory efficiency
    t2 = []
    for wl in ('high_overlap', 'nyc_rare', 'nyc_range', 'multi_range'):
        for v in ('bloom', 'grid', 'cert_independent', 'cert_static', 'cert_adaptive'):
            for b in sorted({r['budget_kib'] for r in summary if r['stage'] == 'main'}):
                r = get(summary, 'main', wl, b, v)
                if not r:
                    t2.append([wl, LABEL[v], b, 'infeasible', '—', '—', '—'])
                    continue
                mem = r['charged_bytes'] if v == 'cert_adaptive' else r['index_bytes']
                kibs = (mem or 0) / 1024
                t2.append([wl, LABEL[v], b, fmt(mem, 0), fmt(r['additional_pruning_pct']),
                           fmt(r['additional_pruning_pct'] / kibs, 2) if kibs and r['additional_pruning_pct'] is not None else '—',
                           fmt((r['bytes_avoided_mean'] or 0) / 1e6, 2)])
    md.append('### Table 2 — Memory efficiency\n\nAdaptive CertSkip memory is its full charged state '
              '(index + proof cache + reader-footer pool + reserve); others are resident index bytes. '
              'Pruning per KiB uses pruning beyond min/max.\n\n' + table(
                  ['Workload', 'Baseline', 'Budget KiB', 'Actual bytes', 'Pruning beyond min/max %',
                   'Pruning % per KiB', 'Compressed MB avoided / query'], t2))

    # Table 3 — workload sensitivity
    t3 = []
    for v in ('minmax', 'bloom', 'grid', 'cert_independent', 'cert_static', 'cert_adaptive'):
        cells = []
        for wl in WORKLOADS:
            r = get(summary, 'main', wl, kib, v)
            cells.append(fmt(r['pruning_pct']) if r else '—')
        t3.append([LABEL[v]] + cells)
    md.append('### Table 3 — Workload sensitivity (row groups skipped %%, %d KiB)\n\n' % kib + table(['Baseline'] + WORKLOADS, t3))
    t3b = []
    for v in ORDER:
        cells = []
        for wl in WORKLOADS:
            r = get(summary, 'main', wl, kib, v)
            cells.append(fmt(r['p50_ms'], 2) if r else '—')
        if any(c != '—' for c in cells):
            t3b.append([LABEL[v]] + cells)
    md.append('### Table 3b — P50 latency ms by workload (%d KiB)\n\n' % kib + table(['Baseline'] + WORKLOADS, t3b))

    # Table 4 — adaptability
    t4 = []
    shift = shift_metrics(rows, kib)
    for v, per in shift.items():
        if v == 'duckdb':
            t4.append([LABEL[v], '—', '—', '—', '—', '—', '—', fmt(mean(p['total'] for p in per), 3)])
            continue
        rec = ','.join('NA' if p['recovery'] is None else str(p['recovery']) for p in per)
        t4.append([LABEL[v], fmt(mean(p['pre'] for p in per)), fmt(mean(p['immediate'] for p in per)),
                   fmt(mean(p['post'] for p in per)), rec, fmt(mean(p['refreshes'] for p in per)),
                   fmt(mean(p['refresh_s'] for p in per), 3), fmt(mean(p['total'] for p in per), 3)])
    md.append('### Table 4 — Adaptability (high-overlap → low-overlap shift at query 200, %d KiB)\n\n' % kib + table(
        ['Baseline', 'Pre-shift pruning %', 'Immediate post-shift (201–220) %', 'Post-shift avg %',
         'Recovery queries (per rep)', 'Refreshes', 'Refresh s', 'Total stream s'], t4))

    # Table 5 — build-inclusive
    t5 = []
    for wl in ('high_overlap', 'nyc_rare', 'nyc_range', 'nyc_mixed'):
        base = get(summary, 'main', wl, kib, 'minmax')
        duck = get(summary, 'main', wl, kib, 'duckdb')
        for v in ORDER:
            r = get(summary, 'main', wl, kib, v)
            if not r:
                continue
            build = r['build_s'] or 0.0
            total = build + r['query_runtime_s']
            def be(ref):
                if ref is None or v in ('minmax', 'duckdb'):
                    return '—'
                save = ref['mean_ms'] - r['mean_ms']
                return 'never' if save <= 0 else str(math.ceil(build * 1e3 / save))
            t5.append([wl, LABEL[v], fmt(build, 3), fmt(r['query_runtime_s'], 3), fmt(r['refresh_s'], 3), fmt(total, 3),
                       be(base), be(duck)])
    md.append('### Table 5 — Build-inclusive evaluation (100 queries, %d KiB)\n\nQuery runtime already includes '
              'synchronous refreshes for adaptive variants (refresh is shown separately, not added twice). '
              'Break-even = ceil(build / mean per-query saving).\n\n' % kib + table(
                  ['Workload', 'Baseline', 'Build s', 'Query runtime s', 'of which refresh s', 'Total s',
                   'Break-even vs min/max (queries)', 'Break-even vs DuckDB (queries)'], t5))

    # Scalability
    ts = []
    for r in summary:
        if r['stage'] == 'scale':
            ts.append([r['dataset'], LABEL[r['variant']], fmt(r['index_bytes'], 0), fmt(r['pruning_pct']),
                       fmt(r['p50_ms'], 2), fmt(r['p95_ms'], 2), fmt(r['build_s'], 2), r['mismatches']])
    if ts:
        md.append('### Scalability (synthetic 100 MB–1 GB, %d KiB, 8 queries × 5)\n\n' % kib + table(
            ['Dataset', 'Baseline', 'Index bytes', 'Pruning %', 'P50 ms', 'P95 ms', 'Build s', 'Mismatches'], ts))
    (out / 'tables.md').write_text('\n\n'.join(md) + '\n')
    (out / 'shift_metrics.json').write_text(json.dumps(
        {str(k): {v: per for v, per in shift_metrics(rows, k).items()} for k in (32, 96, 256)}, indent=1))
    plots(summary, rows, out, kib)
    print('\n\n'.join(md))


def plots(summary, rows, out, kib):
    import matplotlib
    matplotlib.use('Agg')
    import matplotlib.pyplot as plt
    plt.rcParams.update({'font.size': 9, 'axes.spines.top': False, 'axes.spines.right': False})
    tr1 = ['minmax', 'bloom', 'grid', 'cert_independent', 'cert_static', 'cert_adaptive']

    # 1 pruning vs budget
    wls = ['high_overlap', 'multi_range', 'nyc_rare', 'nyc_range']
    fig, axes = plt.subplots(1, 4, figsize=(13, 3.2), sharey=True)
    for ax, wl in zip(axes, wls):
        for v in tr1:
            pts = sorted((r['budget_kib'], r['pruning_pct']) for r in summary
                         if r['stage'] == 'main' and r['workload'] == wl and r['variant'] == v and r['pruning_pct'] is not None)
            if pts:
                ax.plot(*zip(*pts), marker='o', ms=3, color=COLOR[v], label=LABEL[v])
        ax.set_xscale('log', base=2)
        ax.set_title(wl)
        ax.set_xlabel('Memory budget (KiB)')
    axes[0].set_ylabel('Row groups skipped (%)')
    axes[-1].legend(fontsize=7, loc='lower right')
    fig.tight_layout()
    fig.savefig(out / 'fig1_pruning_vs_budget.png', dpi=180)
    plt.close(fig)

    # 2 p50/p95 latency across baselines
    fig, axes = plt.subplots(1, 2, figsize=(12, 3.6))
    for ax, wl in zip(axes, ('high_overlap', 'nyc_rare')):
        vs = [v for v in ORDER if get(summary, 'main', wl, kib, v)]
        p50 = [get(summary, 'main', wl, kib, v)['p50_ms'] for v in vs]
        p95 = [get(summary, 'main', wl, kib, v)['p95_ms'] for v in vs]
        x = np.arange(len(vs))
        ax.bar(x, p50, color=[COLOR[v] for v in vs], label='P50')
        ax.scatter(x, p95, color='k', marker='_', s=200, label='P95', zorder=3)
        ax.set_xticks(x, [LABEL[v] for v in vs], rotation=40, ha='right', fontsize=7)
        ax.set_ylabel('Latency (ms)')
        ax.set_title(f'{wl}, {kib} KiB')
        ax.legend(fontsize=7)
    fig.tight_layout()
    fig.savefig(out / 'fig2_latency.png', dpi=180)
    plt.close(fig)

    # 3 pruning across workloads
    fig, ax = plt.subplots(figsize=(12, 3.6))
    width = 0.13
    for i, v in enumerate(tr1):
        vals = [(get(summary, 'main', wl, kib, v) or {}).get('pruning_pct') or 0 for wl in WORKLOADS]
        ax.bar(np.arange(len(WORKLOADS)) + (i - 2.5) * width, vals, width, color=COLOR[v], label=LABEL[v])
    ax.set_xticks(np.arange(len(WORKLOADS)), WORKLOADS, rotation=20)
    ax.set_ylabel('Row groups skipped (%)')
    ax.set_title(f'Pruning by workload ({kib} KiB)')
    ax.legend(fontsize=7, ncol=3)
    fig.tight_layout()
    fig.savefig(out / 'fig3_pruning_by_workload.png', dpi=180)
    plt.close(fig)

    # 4 shift recovery
    shift = shift_metrics(rows, kib)
    if shift:
        fig, ax = plt.subplots(figsize=(8, 3.6))
        for v, per in shift.items():
            if per and 'blocks' in per[0]:
                b = np.mean([p['blocks'] for p in per], axis=0) * 100
                ax.plot(np.arange(20, 401, 20), b, marker='o', ms=3, color=COLOR[v], label=LABEL[v])
        ax.axvline(200, color='k', ls=':', lw=1)
        ax.set_xlabel('Query number (end of 20-query block)')
        ax.set_ylabel('Row groups skipped (%)')
        ax.set_title(f'Workload shift: high → low overlap ({kib} KiB)')
        ax.legend(fontsize=7)
        fig.tight_layout()
        fig.savefig(out / 'fig4_shift_recovery.png', dpi=180)
        plt.close(fig)

    # 5 build-inclusive cumulative runtime (nyc_rare, rep 1)
    fig, axes = plt.subplots(1, 2, figsize=(12, 3.6))
    for ax, wl in zip(axes, ('nyc_rare', 'high_overlap')):
        for v in ORDER:
            rs = sorted((r for r in rows if r['stage'] == 'main' and r['workload'] == wl and int(r['budget_kib']) == kib
                         and r['variant'] == v and r['kind'] == 'query' and r['rep'] == '1'), key=lambda r: int(r['query']))
            if not rs:
                continue
            s = get(summary, 'main', wl, kib, v)
            build = (s['build_s'] or 0) * 1e3
            cum = build + np.cumsum([float(r['wall_s']) * 1e3 for r in rs])
            ax.plot(np.arange(0, len(rs) + 1), np.concatenate([[build], cum]), color=COLOR[v], label=LABEL[v])
        ax.set_xlabel('Queries executed')
        ax.set_ylabel('Cumulative time incl. build (ms)')
        ax.set_title(f'{wl}, {kib} KiB (repetition 1)')
        ax.set_yscale('log')
    axes[0].legend(fontsize=6)
    fig.tight_layout()
    fig.savefig(out / 'fig5_cumulative_runtime.png', dpi=180)
    plt.close(fig)

    # 6 memory efficiency
    fig, axes = plt.subplots(1, 2, figsize=(11, 3.4))
    for ax, wl in zip(axes, ('high_overlap', 'nyc_rare')):
        for v in ('bloom', 'grid', 'cert_independent', 'cert_static', 'cert_adaptive'):
            pts = []
            for r in summary:
                if r['stage'] == 'main' and r['workload'] == wl and r['variant'] == v and r['additional_pruning_pct'] is not None:
                    mem = r['charged_bytes'] if v == 'cert_adaptive' else r['index_bytes']
                    if mem:
                        pts.append((mem / 1024, r['additional_pruning_pct']))
            if pts:
                ax.plot(*zip(*sorted(pts)), marker='o', ms=3, ls='', color=COLOR[v], label=LABEL[v])
        ax.set_xscale('log')
        ax.set_xlabel('Actual memory used (KiB, log)')
        ax.set_ylabel('Pruning beyond min/max (%)')
        ax.set_title(wl)
    axes[0].legend(fontsize=7)
    fig.tight_layout()
    fig.savefig(out / 'fig6_memory_efficiency.png', dpi=180)
    plt.close(fig)

    # 7 scalability
    sc = [r for r in summary if r['stage'] == 'scale']
    if sc:
        fig, axes = plt.subplots(1, 2, figsize=(11, 3.4))
        sizes = sorted({r['dataset'] for r in sc}, key=lambda d: {'synth_100MB': 1, 'synth_500MB': 2, 'synth_1GB': 3}.get(d, 9))
        for v in ORDER:
            pts = [(i, get(summary, 'scale', 'scale_' + d.split('_')[1], kib, v)) for i, d in enumerate(sizes)]
            pts = [(i, r) for i, r in pts if r]
            if pts:
                axes[0].plot([i for i, _ in pts], [r['p50_ms'] for _, r in pts], marker='o', color=COLOR[v], label=LABEL[v])
                if pts[0][1]['pruning_pct'] is not None:
                    axes[1].plot([i for i, _ in pts], [r['pruning_pct'] for _, r in pts], marker='o', color=COLOR[v])
        for ax, yl in zip(axes, ('P50 latency (ms)', 'Row groups skipped (%)')):
            ax.set_xticks(range(len(sizes)), sizes)
            ax.set_ylabel(yl)
        axes[0].set_yscale('log')
        axes[0].legend(fontsize=7)
        fig.tight_layout()
        fig.savefig(out / 'fig7_scalability.png', dpi=180)
        plt.close(fig)


if __name__ == '__main__':
    main()
