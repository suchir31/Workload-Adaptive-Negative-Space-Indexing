"""Supplementary fairness check: cost of re-reading the Parquet footer per query.

Track 1 shares one uncharged 1 MiB reader-footer pool among the non-session baselines,
while Phase3CertSkip charges its footer pool to the memory budget (25% by default). The
NYC footer (~71 KB) does not fit 25% of 96 KiB, so the adaptive session reopens the
file every query. This measures that effect on nyc_rare at 96 KiB:

  static_pooled      static CertSkip index, footer cached (as in track 1)
  static_unpooled    the same index, reader reopened every query
  adaptive_default   Phase3CertSkip(bypass=False), reader_fraction=0.25 (default)
  adaptive_r075      the same with reader_fraction=0.75 (footer fits; less left for cache)

Usage: .venv/bin/python -m comparative.footer_check --output <dir>
"""
import argparse
import csv
import json
import random
from pathlib import Path
from statistics import median
from time import perf_counter

from certskip.experiments import _rows
from certskip.phase3 import Phase3CertSkip, ReaderPool, execute_fast, pack_phase3, prepare_phase3
from comparative.run import nyc_workloads
from examples.optimization_study import expected


def main():
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument('--output', required=True, type=Path)
    ap.add_argument('--nyc', default='data/real/nyc_taxi_60rg.parquet')
    ap.add_argument('--repeats', type=int, default=3)
    args = ap.parse_args()
    path = str(Path(args.nyc).resolve())
    (name, _, training, evq), *_ = nyc_workloads(Path(path))[0]
    assert name == 'nyc_rare'
    budget = 96 * 1024
    truth = expected(Path(path), list(dict.fromkeys(evq)))
    grouped, gb, *_ = prepare_phase3([path], training, 1000, 'refined')
    ix, _ = pack_phase3(grouped, gb, budget)
    rows = []
    for rep in range(1, args.repeats + 1):
        sessions = {}
        for v, frac in (('adaptive_default', 0.25), ('adaptive_r075', 0.75)):
            s = Phase3CertSkip([path], memory_budget=budget, epoch_size=20, window_size=40, bypass=False,
                               reader_fraction=frac)
            s.train(training)
            sessions[v] = s
        pooled = ReaderPool(max_bytes=1 << 20)
        for qi, q in enumerate(evq, 1):
            order = ['static_pooled', 'static_unpooled', 'adaptive_default', 'adaptive_r075']
            random.Random(rep * 7919 + qi).shuffle(order)
            for v in order:
                t0 = perf_counter()
                if v.startswith('static'):
                    r = execute_fast([path], q, ix, reader_pool=pooled if v == 'static_pooled' else None)
                else:
                    r = sessions[v].execute(q)
                wall = perf_counter() - t0
                assert _rows(r.table) == truth[q]
                rows.append(dict(rep=rep, query=qi, variant=v, wall_ms=wall * 1e3,
                                 skipped=r.stats.row_groups_skipped,
                                 charged=sessions[v].resident_bytes if v in sessions else ix.memory_bytes,
                                 reader_pool=sessions[v]._reader_pool.memory_bytes if v in sessions else ''))
        for s in sessions.values():
            assert s.resident_bytes <= budget
            s.close()
    args.output.mkdir(parents=True, exist_ok=True)
    with (args.output / 'footer_check.csv').open('w', newline='') as f:
        w = csv.DictWriter(f, fieldnames=list(rows[0]))
        w.writeheader()
        w.writerows(rows)
    summary = {}
    for v in ('static_pooled', 'static_unpooled', 'adaptive_default', 'adaptive_r075'):
        rs = [r for r in rows if r['variant'] == v]
        summary[v] = dict(p50_ms=median(r['wall_ms'] for r in rs),
                          pruning_pct=100 * sum(r['skipped'] for r in rs) / (60 * len(rs)),
                          peak_charged=max(r['charged'] for r in rs),
                          reader_pool_bytes_max=max((r['reader_pool'] or 0) for r in rs), samples=len(rs))
    (args.output / 'footer_check.json').write_text(json.dumps(summary, indent=1) + '\n')
    print(json.dumps(summary, indent=1))


if __name__ == '__main__':
    main()
