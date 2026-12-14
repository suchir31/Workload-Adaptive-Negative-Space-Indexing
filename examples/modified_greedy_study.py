"""Modified greedy (max of greedy and best feasible singleton) vs greedy vs independent.

Part 1: the 24 small 18-proof exact instances, re-run from the costs, benefits and
budgets stored in docs/experiments/optimization/measured/exact.csv, with the optimum
recomputed by exhaustive search.
Part 2: the 72 selector cells of the optimization study (2 sizes x 3 seeds x 2 data
modes x 2 candidate generators x 3 budgets), rebuilt from the hash-checked data files
with the same workload code, selector inputs and held-out queries. No exact optimum
is available at this size; each policy's training value is divided by a valid upper
bound on the optimum (certskip.selection.coverage_upper_bound), giving a certified
lower bound on its fraction of optimum. Held-out pruning is measured by executing the
16 held-out queries with each policy's index and checking every result against DuckDB.
"""
import argparse
import csv
import json
import statistics
import sys
from pathlib import Path
from time import perf_counter

from certskip import _native
from certskip.engine import CertificateIndex, execute
from certskip.optimized import prepare
from certskip.selection import coverage_upper_bound, coverage_value, select_modified
from examples.optimization_study import diverse, expected, checked, data_file

sys.path.insert(0, str(Path(__file__).parent))
from manifest_util import sha256, write_manifest  # noqa: E402

EXACT = Path('docs/experiments/optimization/measured/exact.csv')
POOLS = Path('docs/experiments/optimization/measured/candidate_pools.csv')
SUMMARY = Path('docs/experiments/optimization/measured/selector_summary.csv')


def optimum(costs, benefits, budget):
    best = 0
    n = len(costs)

    def search(i, cost, covered):
        nonlocal best
        if cost > budget:
            return
        if i == n:
            best = max(best, sum(covered.values()))
            return
        search(i + 1, cost, covered)
        search(i + 1, cost + costs[i], {**covered, **benefits[i]})
    search(0, 0, {})
    return best


def policies(costs, benefits, budget):
    return dict(greedy=list(_native.select(costs, benefits, budget, True)),
                independent=list(_native.select(costs, benefits, budget, False)),
                modified=select_modified(costs, benefits, budget))


def part_exact(out):
    rows = []
    for r in csv.DictReader(EXACT.open()):
        if r['repetition'] != '1':
            continue
        costs = json.loads(r['costs'])
        benefits = [{int(k): v for k, v in b.items()} for b in json.loads(r['benefits'])]
        budget = int(r['budget_bytes'])
        opt = optimum(costs, benefits, budget)
        assert opt == float(r['optimal']), (r['instance'], opt, r['optimal'])
        sel = policies(costs, benefits, budget)
        vals = {k: coverage_value(benefits, v) for k, v in sel.items()}
        assert vals['greedy'] == float(r['greedy'])
        rows.append(dict(instance=int(r['instance']), rows=r['rows'], seed=r['seed'], strategy=r['strategy'],
                         budget_bytes=budget, optimal=opt,
                         **{f'{k}_value': v for k, v in vals.items()},
                         **{f'{k}_fraction': (v / opt if opt else 1.0) for k, v in vals.items()},
                         modified_used_singleton=sel['modified'] != sel['greedy']))
    out['exact'] = rows
    return rows


def part_cells(out):
    pools = {(r['rows'], r['seed'], r['mode'], r['strategy']): r for r in csv.DictReader(POOLS.open())}
    hist = {(r['rows'], r['seed'], r['mode'], r['strategy'], r['budget_bytes']): r
            for r in csv.DictReader(SUMMARY.open())}
    rows, inputs = [], set()
    root = Path('results/optimization-study')
    for n in (100000, 1000000):
        for seed in (71, 103, 211):
            w, queries = diverse(seed)
            for mode in ('correlated', 'independent'):
                path = data_file(root, n, seed, mode)
                inputs.add(path)
                truth = expected(path, queries)
                for strategy in ('queries', 'merged'):
                    key = (str(n), str(seed), mode, strategy)
                    assert sha256(path) == pools[key]['data_sha256'], key
                    cs, bs, *_ = prepare([str(path)], w, 48, strategy)
                    assert len(cs) == int(pools[key]['verified_proofs']), key
                    costs = [len(c.encode()) for c in cs]
                    for budget in (8192, 24576, 65536):
                        avail = budget - CertificateIndex().memory_bytes
                        t0 = perf_counter()
                        sel = policies(costs, bs, avail)
                        ub = coverage_upper_bound(costs, bs, avail) if cs else 0.0
                        rec = dict(rows=n, seed=seed, mode=mode, strategy=strategy, budget_bytes=budget,
                                   proofs=len(cs), upper_bound=ub, selection_seconds=perf_counter() - t0)
                        for name, ids in sel.items():
                            ix = CertificateIndex()
                            ix._payload = b''.join(cs[i].encode() for i in ids)
                            assert ix.memory_bytes <= budget
                            skipped = saved = total = 0
                            for q in queries:
                                res = execute([path], q, ix)
                                checked(res, truth[q])
                                skipped += res.stats.row_groups_skipped
                                saved += res.stats.estimated_bytes_skipped
                                total += res.stats.row_groups_skipped + res.stats.row_groups_read
                            val = coverage_value(bs, ids)
                            rec[f'{name}_train_value'] = val
                            rec[f'{name}_fraction_lb'] = val / ub if ub else 1.0
                            rec[f'{name}_heldout_pruning_pct'] = 100 * skipped / total
                            rec[f'{name}_heldout_bytes'] = saved / len(queries)
                            rec[f'{name}_selected'] = len(ids)
                        rec['modified_used_singleton'] = sel['modified'] != sel['greedy']
                        h = hist[(str(n), str(seed), mode, strategy, str(budget))]
                        rec['matches_historical_greedy'] = abs(rec['greedy_heldout_pruning_pct'] -
                                                               float(h['greedy_pruning_pct'])) < 1e-9
                        rec['matches_historical_independent'] = abs(rec['independent_heldout_pruning_pct'] -
                                                                    float(h['independent_pruning_pct'])) < 1e-9
                        rows.append(rec)
                    print('cell', key, flush=True)
    out['cells'] = rows
    return rows, sorted(inputs)


def stats(rows, col):
    v = [r[col] for r in rows]
    return dict(mean=statistics.fmean(v), min=min(v))


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument('--output', required=True, type=Path)
    a = p.parse_args()
    root = a.output.resolve()
    root.mkdir(parents=True, exist_ok=False)
    t0 = perf_counter()
    out = {}
    ex = part_exact(out)
    cells, inputs = part_cells(out)
    for name, data in (('exact.csv', ex), ('cells.csv', cells)):
        with (root / name).open('w', newline='') as f:
            wr = csv.DictWriter(f, fieldnames=list(data[0]))
            wr.writeheader()
            wr.writerows(data)
    pol = ('greedy', 'modified', 'independent')
    nonzero = [r for r in cells if r['upper_bound'] > 0]
    summary = dict(
        exact_instances=len(ex),
        exact={k: stats(ex, f'{k}_fraction') for k in pol},
        exact_singleton_used=sum(r['modified_used_singleton'] for r in ex),
        cells=len(cells), cells_with_proofs=len(nonzero),
        cells_fraction_lower_bound={k: stats(nonzero, f'{k}_fraction_lb') for k in pol},
        cells_heldout_pruning_pct={k: stats(cells, f'{k}_heldout_pruning_pct') for k in pol},
        cells_singleton_used=sum(r['modified_used_singleton'] for r in cells),
        cells_modified_vs_greedy_heldout=dict(
            wins=sum(r['modified_heldout_bytes'] > r['greedy_heldout_bytes'] for r in cells),
            ties=sum(r['modified_heldout_bytes'] == r['greedy_heldout_bytes'] for r in cells),
            losses=sum(r['modified_heldout_bytes'] < r['greedy_heldout_bytes'] for r in cells)),
        cells_greedy_vs_independent_heldout=dict(
            wins=sum(r['greedy_heldout_bytes'] > r['independent_heldout_bytes'] for r in cells),
            ties=sum(r['greedy_heldout_bytes'] == r['independent_heldout_bytes'] for r in cells),
            losses=sum(r['greedy_heldout_bytes'] < r['independent_heldout_bytes'] for r in cells)),
        historical_reproduced=dict(greedy=sum(r['matches_historical_greedy'] for r in cells),
                                   independent=sum(r['matches_historical_independent'] for r in cells)),
        seconds=perf_counter() - t0)
    (root / 'summary.json').write_text(json.dumps(summary, indent=1) + '\n')
    write_manifest(root, inputs=inputs + [EXACT, POOLS, SUMMARY],
                   citation='Khuller, Moss, Naor. The budgeted maximum coverage problem. '
                            'Inf. Process. Lett. 70(1):39-45, 1999. Proven ratio for modified greedy: (1-1/e)/2.')
    print(json.dumps(summary, indent=1))


if __name__ == '__main__':
    main()
