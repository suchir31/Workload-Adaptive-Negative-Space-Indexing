"""Isolate fresh versus reused connections in the original Arrow/DuckDB adapter."""
import argparse
from contextlib import ExitStack
import csv
from dataclasses import asdict
import json
from pathlib import Path
import random
from statistics import mean
from tempfile import TemporaryDirectory
from time import perf_counter

import duckdb

from certskip import CertSkip, build_index, execute, execute_sql
from certskip.experiments import generate_dataset, example_workloads, _workload, _rows


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--groups', type=int, default=100)
    parser.add_argument('--group-size', type=int, default=10000)
    parser.add_argument('--queries', type=int, default=40)
    parser.add_argument('--repeats', type=int, default=3)
    parser.add_argument('--budget', type=int, default=8192)
    parser.add_argument('--seed', type=int, default=71)
    parser.add_argument('--output', type=Path, required=True)
    args = parser.parse_args()
    if args.queries < 1 or args.repeats < 1:
        parser.error('--queries and --repeats must be positive')
    samples = []
    with TemporaryDirectory(prefix='certskip-connection-') as directory:
        path = Path(directory) / 'data.parquet'
        generate_dataset(path, groups=args.groups, group_size=args.group_size, seed=args.seed)
        first, shifted = example_workloads()
        queries = first + shifted
        training = _workload(first)
        index = build_index([path], training, args.budget)
        truth = {q: _rows(execute_sql([path], 'SELECT * FROM certskip_input WHERE ' + q.sql()))
                 for q in queries}
        for rep in range(1, args.repeats + 1):
            # No adaptive refresh in this connection-only comparison. Each session
            # independently builds the identical deterministic original index.
            with ExitStack() as stack:
                conn = stack.enter_context(duckdb.connect())
                sessions = {name: stack.enter_context(CertSkip(
                    [path], memory_budget=args.budget, epoch_size=args.queries + len(queries) + 1,
                    candidate_strategy='queries', reuse_connection=reuse))
                    for name, reuse in [('session_fresh', False), ('session_reused', True)]}
                for session in sessions.values():
                    session.train(training)
                    assert session.index._payload == index._payload
                calls = {'standalone_fresh': lambda q: execute([path], q, index),
                         'standalone_reused': lambda q: execute([path], q, index, connection=conn),
                         **{name: s.execute for name, s in sessions.items()}}
                # Warm every predicate/path; the epoch includes warm-up observations
                # so neither session refreshes during the connection-only comparison.
                for q in queries:
                    for name, call in calls.items():
                        result = call(q)
                        assert _rows(result.table) == truth[q]
                rng = random.Random(args.seed + rep)
                for qi in range(args.queries):
                    q = queries[qi % len(queries)]
                    order = list(calls)
                    rng.shuffle(order)
                    for name in order:
                        start = perf_counter()
                        result = calls[name](q)
                        elapsed = perf_counter() - start
                        assert _rows(result.table) == truth[q]
                        samples.append(dict(repetition=rep, query_id=qi + 1, policy=name,
                                            wall_seconds=elapsed, index_bytes=index.memory_bytes,
                                            correct=True, **asdict(result.stats)))
                assert all(s.refresh_count == 1 for s in sessions.values())
    args.output.parent.mkdir(parents=True, exist_ok=True)
    with args.output.open('w', newline='') as f:
        writer = csv.DictWriter(f, fieldnames=list(samples[0]))
        writer.writeheader()
        writer.writerows(samples)
    print(json.dumps({name: {'mean_ms': 1000 * mean(r['wall_seconds'] for r in samples if r['policy'] == name),
                             'samples': sum(r['policy'] == name for r in samples)}
                      for name in calls}, indent=2))


if __name__ == '__main__':
    main()
