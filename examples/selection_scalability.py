"""Greedy selection cost versus candidate-pool size, relative to index construction.

Reuses the hash-checked 1M-row correlated dataset from the optimization study. Each
pool comes from N distinct off-diagonal box queries (seeded), verified against all 100
row groups. For each pool it times, as medians of --repeats runs:

- cold preparation (verification with no proof cache), as in an initial build;
- warm preparation (every outcome cached), the steady-state adaptive refresh;
- native greedy `select` alone;
- the complete `pack` used by OptimizedCertSkip (greedy + compiled index + exact fill);
- `prepare_phase3` (warm) and `pack_phase3`, the Phase3CertSkip equivalents.

The selection algorithm is unchanged; this only measures it.
"""
import argparse
import csv
import json
from pathlib import Path
import platform
import random
from statistics import median
import sys
from time import perf_counter

import duckdb
import pyarrow as pa

from certskip import Interval as I, Region as R, Workload, _native
from certskip.optimized import compiled_certificate_costs, pack, prepare
from certskip.phase3 import pack_phase3, prepare_phase3
from examples.adaptive_packing_rerun import BASE, DATA, digest, read


def queries(n, seed=71):
    rng = random.Random(seed)
    out, seen = [], set()
    while len(out) < n:
        w = rng.randrange(2, 9)
        a = rng.randrange(0, 100 - w)
        b = rng.randrange(0, 100 - w)
        if abs(a - b) <= w + 1 or (a, b, w) in seen:
            continue  # keep boxes off the diagonal, where certificates exist
        seen.add((a, b, w))
        out.append(R.of(x=I(a, a + w), y=I(b, b + w)))
    return out


def timed(fn, repeats):
    times, out = [], None
    for _ in range(repeats):
        start = perf_counter()
        out = fn()
        times.append(perf_counter() - start)
    return median(times), out


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument('--output', required=True, type=Path)
    p.add_argument('--sizes', nargs='+', type=int, default=[40, 160, 640, 2560])
    p.add_argument('--budgets', nargs='+', type=int, default=[32768, 98304, 1 << 20])
    p.add_argument('--repeats', type=int, default=3)
    p.add_argument('--pack-limit', type=int, default=160,
                   help='largest pool for OptimizedCertSkip.pack (its exact fill grows superlinearly)')
    args = p.parse_args()
    path = (DATA / 'correlated-1000000-71.parquet').resolve()
    hashes = {(int(r['rows']), int(r['seed']), r['mode']): r['data_sha256'] for r in read(BASE / 'candidate_pools.csv')}
    assert digest(path) == hashes[1000000, 71, 'correlated'], 'Historical dataset changed'
    rows = []
    for n in args.sizes:
        w = Workload()
        for q in queries(n):
            w.observe(q)
        files = [str(path)]
        cold, (cs, bs, cache, *_rest) = timed(lambda: prepare(files, w, n, 'queries'), 1)
        warm, (cs, bs, cache, *_rest) = timed(lambda: prepare(files, w, n, 'queries', cache=cache), args.repeats)
        warm3, prepared3 = timed(lambda: prepare_phase3(files, w, n, 'queries'), 1)
        grouped, group_bytes = prepared3[0], prepared3[1]
        costs = compiled_certificate_costs(cs)
        keys = len({k for b in bs for k in b})
        for budget in args.budgets:
            sel, ids = timed(lambda: _native.select(costs, bs, budget, True), args.repeats)
            if n <= args.pack_limit:
                full, (index, chosen) = timed(lambda: pack(cs, bs, budget, fixed_bytes=1024), args.repeats)
                packed = dict(pack_ms=1e3 * full, selected=len(chosen), index_bytes=index.memory_bytes,
                              select_share_of_warm_refresh=full / (warm + full),
                              select_share_of_cold_build=full / (cold + full))
            else:
                packed = dict(pack_ms='', selected='', index_bytes='',
                              select_share_of_warm_refresh='', select_share_of_cold_build='')
            p3, (ix3, chosen3) = timed(lambda: pack_phase3(grouped, group_bytes, budget), args.repeats)
            rows.append(dict(
                distinct_queries=n, candidates=n, certificates=len(cs), benefit_keys=keys,
                phase3_entries=len(grouped), budget_bytes=budget,
                cold_prepare_ms=1e3 * cold, warm_prepare_ms=1e3 * warm,
                native_select_ms=1e3 * sel, native_selected=len(ids), **packed,
                phase3_prepare_cold_ms=1e3 * warm3, phase3_pack_ms=1e3 * p3,
                phase3_selected=len(chosen3), phase3_index_bytes=ix3.memory_bytes))
            print({k: (round(v, 3) if isinstance(v, float) else v) for k, v in rows[-1].items()}, flush=True)
    args.output.mkdir(parents=True, exist_ok=True)
    with (args.output / 'selection_scalability.csv').open('w', newline='') as f:
        wr = csv.DictWriter(f, fieldnames=list(rows[0]))
        wr.writeheader()
        wr.writerows(rows)
    (args.output / 'manifest.json').write_text(json.dumps(dict(
        dataset=str(path), data_sha256=digest(path), sizes=args.sizes, budgets=args.budgets, pack_limit=args.pack_limit,
        repeats=args.repeats, python=sys.version.split()[0], platform=platform.platform(),
        pyarrow=pa.__version__, duckdb=duckdb.__version__), indent=2) + '\n')


if __name__ == '__main__':
    main()
