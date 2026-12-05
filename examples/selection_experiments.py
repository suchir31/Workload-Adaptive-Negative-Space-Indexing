"""Controlled selector and causal adaptation experiments using existing CertSkip code.

Run: MPLCONFIGDIR=/tmp/certskip-mpl .venv/bin/python -m examples.selection_experiments
No engine changes: capture the existing build's verified pool at its selector boundary.
"""
import argparse
import csv
from dataclasses import asdict
import hashlib
import json
from pathlib import Path
import platform
import random
import sys
from time import perf_counter
from unittest.mock import patch

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq
from certskip import _native
from certskip.engine import (Certificate, CertificateIndex, Workload, build_index_report,
                             execute, execute_sql, _snapshot, _compressed_bytes)
from certskip.experiments import generate_dataset, _rows
from certskip.predicates import Interval as I, Region as R
from certskip.session import CertSkip


def workload(queries):
    w = Workload()
    for q in queries:
        w.observe(q)
    return w


def templates(scenario, shifted=False):
    # Explicit geometry, chosen before measuring either algorithm. Same data generator.
    if scenario in ('high_overlap', 'random'):
        boxes = [(10 + 8*c + d, 17 + 8*c - d, 60 + 8*c + d, 67 + 8*c - d)
                 for c in range(4) for d in range(3)]
    else:
        boxes = [(3 + 7*c, 7 + 7*c, 60, 64) for c in range(6)]
        boxes += [(3 + 7*c, 7 + 7*c, 80, 84) for c in range(6)]
    return [R.of(x=I(c, d), y=I(a, b)) if shifted else R.of(x=I(a, b), y=I(c, d))
            for a, b, c, d in boxes]


def narrowed(q):
    return R(tuple((name, I(bound.lower + (1 if name == 'x' else 0), bound.upper))
                   for name, bound in q.terms))


def prepare(path, training):
    captured = {}
    def capture(costs, benefits, budget, overlap):
        captured.update(costs=costs, benefits=benefits)
        return list(range(len(costs)))  # All already verified proofs, including zero-benefit ones.
    with patch.object(_native, 'select', capture):
        report = build_index_report([path], training, 10**9, candidate_strategy='queries')
    captured['records'] = [c.encode() for c in report.index.certificates()]
    assert captured['costs'] == [len(r) for r in captured['records']]
    return captured, report.stats


def select(pool, budget, overlap):
    start = perf_counter()
    index = CertificateIndex()
    ids = _native.select(pool['costs'], pool['benefits'], budget-index.memory_bytes, overlap)
    index._payload = b''.join(pool['records'][i] for i in ids)
    elapsed = perf_counter() - start
    assert index.memory_bytes <= budget
    return index, ids, elapsed


def coverage(pool, ids):
    unique = {}
    raw = 0
    for i in ids:
        raw += sum(pool['benefits'][i].values())
        unique.update(pool['benefits'][i])
    value = sum(unique.values())
    return value, raw, (raw-value)/raw if raw else 0


def write_csv(path, rows):
    if not rows:
        return
    with path.open('w', newline='') as f:
        w = csv.DictWriter(f, fieldnames=list(rows[0]))
        w.writeheader()
        w.writerows(rows)


def reference(path, queries, out, scenario):
    expected = {}
    for q in dict.fromkeys(queries):
        start = perf_counter()
        table = execute_sql([path], 'SELECT * FROM certskip_input WHERE ' + q.sql())
        expected[q] = _rows(table)
        out.append(dict(scenario=scenario, query=q.sql(), rows=table.num_rows,
                        seconds=perf_counter()-start))
    return expected


def check(table, expected):
    assert _rows(table) == expected, 'Row multiset differs from native DuckDB'


def optimal_trial(pool, scenario, rows, seed):
    # Restrict to first two certifiable groups to retain real overlap in 18 proofs.
    certs = [Certificate.decode(r) for r in pool['records']]
    groups = sorted({c.row_group for c in certs})[:2]
    eligible = [i for i,c in enumerate(certs) if c.row_group in groups]
    if len(eligible) < 15:
        return
    ids = sorted(random.Random(seed).sample(eligible, min(18, len(eligible))))
    small = {k: [pool[k][i] for i in ids] for k in ('costs', 'benefits', 'records')}
    empty = CertificateIndex().memory_bytes
    budget = empty + sum(small['costs'])//3
    # Exhaustive feasible-subset search with incremental unions and budget pruning.
    for rep in range(1, 4):
        index, selected, seconds = select(small, budget, True)
        greedy, _, _ = coverage(small, selected)
        start = perf_counter()
        best = 0
        def visit(i, cost, covered):
            nonlocal best
            if cost > budget-empty:
                return
            if i == len(ids):
                best = max(best, sum(covered.values()))
                return
            visit(i+1, cost, covered)
            visit(i+1, cost+small['costs'][i], covered | small['benefits'][i])
        visit(0, 0, {})
        exact_time = perf_counter()-start
        assert greedy <= best
        rows.append(dict(scenario=scenario, repetition=rep, candidates=len(ids), budget_bytes=budget,
                         greedy_benefit=greedy, optimal_benefit=best, quality=greedy/best if best else 1,
                         greedy_seconds=seconds, optimal_seconds=exact_time,
                         pool_candidate_ids=json.dumps(ids)))


def run(args):
    out = Path(args.output).resolve()
    out.mkdir(parents=True, exist_ok=True)
    query_rows, selection_rows, adaptive_rows, refresh_rows, refs, optimal_rows, pools = [], [], [], [], [], [], []
    manifests = []
    started = perf_counter()
    for scenario in ('high_overlap', 'low_overlap', 'random'):
        print('Preparing', scenario, flush=True)
        path = out / (scenario + '.parquet')
        generate_dataset(path, mode='independent' if scenario == 'random' else 'correlated',
                         groups=args.groups, group_size=args.group_size, seed=args.seed)
        base = templates(scenario)
        train_rng, eval_rng = random.Random(args.seed+1), random.Random(args.seed+2)
        train_queries = [train_rng.choice(base) for _ in range(240)]
        eval_queries = [narrowed(eval_rng.choice(base)) for _ in range(args.eval_queries)]
        assert not set(train_queries) & set(eval_queries)
        train = workload(train_queries)
        pool, prep = prepare(path, train)
        # Budget reference includes actual encoded proof size; random control may have no proofs.
        with _snapshot(str(path)) as (parquet, version, reader):
            nominal = [len(Certificate(str(path), version, g, q,
                           _compressed_bytes(parquet.metadata.row_group(g))).encode())
                       for g in range(args.groups) for q in base]
        size_basis = sum(pool['costs']) if pool['costs'] else sum(nominal)
        empty = CertificateIndex().memory_bytes
        budgets = [empty + int(size_basis*f) for f in (.1, .25, .5)]
        for i, record in enumerate(pool['records']):
            pools.append(dict(scenario=scenario, candidate_id=i, cost=pool['costs'][i],
                              certificate=record.decode().strip(), benefits=json.dumps(pool['benefits'][i])))
        manifest = dict(scenario=scenario, rows=args.groups*args.group_size, groups=args.groups,
                        file_sha256=hashlib.sha256(path.read_bytes()).hexdigest(),
                        preparation=asdict(prep), budgets=budgets, budget_basis_bytes=size_basis,
                        budget_basis='verified encodings' if pool['costs'] else 'hypothetical encodings (no verified proofs)',
                        training=[q.to_dict() for q in train_queries], evaluation=[q.to_dict() for q in eval_queries])
        manifests.append(manifest)
        expected = reference(path, eval_queries, refs, scenario)
        for budget in budgets:
            # Warm both selector paths, then interleave queries and policies deterministically.
            check(execute([path], eval_queries[0]).table, expected[eval_queries[0]])
            for policy in (True, False):
                ix, _, _ = select(pool, budget, policy)
                check(execute([path], eval_queries[0], ix).table, expected[eval_queries[0]])
            for rep in range(1, args.repeats+1):
                variants = {'ordinary': None}
                decoded = {'ordinary': []}
                order = ['greedy', 'independent']
                random.Random(args.seed+rep).shuffle(order)
                for name in order:
                    ix, ids, seconds = select(pool, budget, name == 'greedy')
                    variants[name] = ix
                    decoded[name] = list(ix.certificates())
                    unique, raw, redundant = coverage(pool, ids)
                    selection_rows.append(dict(scenario=scenario, budget_bytes=budget, repetition=rep,
                        policy=name, index_bytes=ix.memory_bytes, selected=len(ids),
                        selection_seconds=seconds, unique_training_bytes=unique, raw_training_bytes=raw,
                        redundant_fraction=redundant, selected_ids=json.dumps(ids)))
                rng = random.Random(args.seed+rep)
                for qi, q in enumerate(eval_queries, 1):
                    names = list(variants)
                    rng.shuffle(names)
                    for name in names:
                        matches = [c for c in decoded[name] if _native.covers(c.region.to_dict(), q.to_dict())]
                        raw_bytes = sum(c.estimated_bytes for c in matches)
                        unique_bytes = sum({c.row_group: c.estimated_bytes for c in matches}.values())
                        result = execute([path], q, variants[name])
                        check(result.table, expected[q])
                        query_rows.append(dict(scenario=scenario, budget_bytes=budget, repetition=rep,
                            policy=name, query_id=qi, index_bytes=variants[name].memory_bytes if variants[name] else empty,
                            redundant_eval_fraction=(raw_bytes-unique_bytes)/raw_bytes if raw_bytes else 0,
                            correctness=True, **asdict(result.stats)))
            print(scenario, 'selector budget', budget, 'complete', flush=True)
        optimal_trial(pool, scenario, optimal_rows, args.seed)
        # Online sessions use only already-completed queries through the production API.
        # Same 400-query stream and starting payload across all three repetitions.
        rng = random.Random(args.seed+3)
        stream = [rng.choice(base if i < 200 else templates(scenario, True)) for i in range(400)]
        manifest['stream'] = [q.to_dict() for q in stream]
        manifest['adaptive_budget'] = budgets[1]
        stream_expected = reference(path, stream, refs, scenario)
        for rep in range(1, args.repeats+1):
            adaptive = CertSkip([path], memory_budget=budgets[1], epoch_size=20, window_size=40,
                                candidate_strategy='queries')
            initial = adaptive.train(train)
            fixed = initial.index
            manifest.setdefault('initial_builds', []).append(asdict(initial.stats))
            check(execute([path], stream[0], fixed).table, stream_expected[stream[0]])
            rng = random.Random(args.seed+rep)
            for qi, q in enumerate(stream, 1):
                names = ['static', 'adaptive']
                rng.shuffle(names)
                for name in names:
                    old = set(c.encode() for c in adaptive.index.certificates()) if name == 'adaptive' else set()
                    before = adaptive.refresh_count
                    if name == 'adaptive':
                        assert adaptive.workload.snapshot() == workload(stream[max(0, qi-41):qi-1]).snapshot()
                    start = perf_counter()
                    result = adaptive.execute(q) if name == 'adaptive' else execute([path], q, fixed)
                    wall = perf_counter()-start
                    check(result.table, stream_expected[q])
                    refresh_seconds = 0
                    if name == 'adaptive' and adaptive.refresh_count != before:
                        new = set(c.encode() for c in adaptive.index.certificates())
                        refresh_seconds = adaptive.last_build.total_seconds
                        refresh_rows.append(dict(scenario=scenario, repetition=rep, before_query=qi,
                            latest_observation=qi-1, window_start=max(1, qi-40),
                            removed=len(old-new), added=len(new-old), retained=len(old & new),
                            **asdict(adaptive.last_build)))
                    adaptive_rows.append(dict(scenario=scenario, budget_bytes=budgets[1], repetition=rep,
                        policy=name, query_id=qi, block=(qi-1)//20+1, wall_seconds=wall,
                        refresh_seconds=refresh_seconds, index_bytes=(adaptive.index if name == 'adaptive' else fixed).memory_bytes,
                        correctness=True, **asdict(result.stats)))
                if qi % 100 == 0:
                    print(scenario, 'online repetition', rep, 'query', qi, flush=True)
            write_csv(out/'adaptation.csv', adaptive_rows)
            write_csv(out/'refreshes.csv', refresh_rows)
        for filename, rows in [('queries.csv', query_rows), ('selection.csv', selection_rows),
                               ('references.csv', refs), ('optimal.csv', optimal_rows), ('candidates.csv', pools)]:
            write_csv(out/filename, rows)
        (out/'manifest.json').write_text(json.dumps(dict(seed=args.seed, repeats=args.repeats,
            python=sys.version, platform=platform.platform(), pyarrow=pa.__version__, duckdb=duckdb.__version__,
            seconds=perf_counter()-started, scenarios=manifests), indent=2))
    print('Finished in', perf_counter()-started, 'seconds:', out, flush=True)


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--output', default='results/selection-study')
    parser.add_argument('--groups', type=int, default=100)
    parser.add_argument('--group-size', type=int, default=10000)
    parser.add_argument('--eval-queries', type=int, default=24)
    parser.add_argument('--repeats', type=int, default=3)
    parser.add_argument('--seed', type=int, default=71)
    run(parser.parse_args())
