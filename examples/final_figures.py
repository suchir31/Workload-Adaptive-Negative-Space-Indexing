"""Final report figures, regenerated only from committed summary CSVs (no timing runs)."""
import argparse
import csv
from pathlib import Path

RERUN = Path('docs/experiments/optimization/rerun')
POLICIES = ['original_static', 'original_periodic', 'cache_lookup', 'full']
STAGES = [('as-found-primary', 'As found'), ('packing-only-primary', '+ packing fast path'),
          ('final-grid', '+ compact cache key'), ('exact-fill-grid', '+ exact fill (final)')]


def load(path):
    with Path(path).open() as f:
        return list(csv.DictReader(f))


def label(r):
    data = 'random' if r['mode'] == 'independent' else 'corr'
    return f"{int(r['rows'])//1000}k/s{r['seed']}/{int(r['budget_bytes'])//1024}KiB/{data}"


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument('--output', default='docs/experiments/final', type=Path)
    args = p.parse_args()
    import matplotlib
    matplotlib.use('Agg')
    import matplotlib.pyplot as plt
    args.output.mkdir(parents=True, exist_ok=True)

    primary = lambda r: (r['rows'], r['seed'], r['budget_bytes'], r['mode']) == ('1000000', '71', '98304', 'correlated')
    fig, axes = plt.subplots(1, 3, figsize=(16, 4.6), constrained_layout=True)
    for j, (field, title) in enumerate([('wall_seconds', 'Total time, 400 queries (s)'),
                                        ('post_shift_pruning_pct', 'Post-shift pruning (%)'),
                                        ('resident_peak', 'Resident peak (charged scope, B)')]):
        for i, (stage, name) in enumerate(STAGES):
            rows = {r['policy']: r for r in load(RERUN/f'summary-{stage}.csv') if primary(r)}
            vals = [float(rows[p][field]) for p in ('cache_lookup', 'full')]
            axes[j].bar([k + (i - 1.5) * .2 for k in range(2)], vals, width=.2, label=name)
        axes[j].set_xticks(range(2), ['cache_lookup (default)', 'full (triggers)'])
        axes[j].set_title(title)
        axes[j].grid(axis='y', alpha=.2)
    axes[0].legend(fontsize=8)
    fig.suptitle('Primary case (1M correlated rows, seed 71, 98,304 B): each packing change in turn; '
                 'contemporaneous controls in the report')
    fig.savefig(args.output/'primary_stages.png', dpi=160)
    plt.close(fig)

    final = load(RERUN/'summary-exact-fill-grid.csv')
    cases = sorted({(r['rows'], r['seed'], r['budget_bytes'], r['mode']) for r in final},
                   key=lambda k: (k[3], int(k[0]), int(k[1]), int(k[2])))
    fig, axes = plt.subplots(1, 2, figsize=(16, 5.5), constrained_layout=True)
    names = []
    for i, policy in enumerate(POLICIES):
        rows = [next(r for r in final if (r['rows'], r['seed'], r['budget_bytes'], r['mode']) == k
                     and r['policy'] == policy) for k in cases]
        names = [label(r) for r in rows]
        x = [j + (i - 1.5) * .2 for j in range(len(cases))]
        axes[0].bar(x, [float(r['wall_seconds']) for r in rows], width=.2, label=policy)
        axes[1].bar(x, [float(r['post_shift_pruning_pct']) for r in rows], width=.2, label=policy)
    for ax in axes:
        ax.set_xticks(range(len(cases)), names, rotation=45, ha='right')
        ax.grid(axis='y', alpha=.2)
    fig.legend(*axes[0].get_legend_handles_labels(), loc='outside upper center', ncols=4, fontsize=9)
    axes[0].set(ylabel='400-query total incl. refresh (s)', title='All nine adaptive cases, final code')
    axes[1].set(ylabel='Post-shift pruning (%)', title='All nine adaptive cases, final code')
    fig.savefig(args.output/'nine_cases.png', dpi=160)
    plt.close(fig)
    print('wrote', args.output/'primary_stages.png', args.output/'nine_cases.png')


if __name__ == '__main__':
    main()
