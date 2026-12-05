"""Final correctness-only validation of the submitted adaptive session (no timing claims).

For every historical adaptive case, runs the default session (cache_lookup) with fresh
and with session-reused DuckDB connections, plus trigger-based `full`, over the same
400-query stream. Every result is checked against native DuckDB SQL; fresh and reused
sessions must make identical pruning and refresh decisions; charged state must stay
within budget. Inputs are the hash-checked datasets used by the adaptive rerun.
"""
import argparse
import json
from pathlib import Path
import platform
import sys
from time import perf_counter

import duckdb
import pyarrow as pa

from certskip import OptimizedCertSkip
from certskip.experiments import _rows
from examples.adaptive_packing_rerun import DATA, cases, digest, read, BASE, sequence
from examples.optimization_study import expected

VARIANTS = {
    'cache_lookup_fresh': dict(triggers=False, reuse_connection=False),
    'cache_lookup_reused': dict(triggers=False, reuse_connection=True),
    'full_reused': dict(triggers=True, reuse_connection=True),
}


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument('--output', required=True, type=Path)
    args = p.parse_args()
    hashes = {(int(r['rows']), int(r['seed']), r['mode']): r['data_sha256']
              for r in read(BASE/'candidate_pools.csv')}
    started, checked, out = perf_counter(), 0, []
    for n, seed, budget, mode in cases():
        path = (DATA/f'{mode}-{n}-{seed}.parquet').resolve()
        assert digest(path) == hashes[n, seed, mode], 'Historical dataset changed'
        training, stream = sequence(seed)
        truth = expected(path, stream)
        options = dict(memory_budget=budget, epoch_size=20, window_size=40, candidate_strategy='queries')
        sessions = {k: OptimizedCertSkip([path], **options, **v) for k, v in VARIANTS.items()}
        peak = {k: 0 for k in sessions}
        try:
            for s in sessions.values():
                s.train(training)
            for q in stream:
                results = {k: s.execute(q) for k, s in sessions.items()}
                for k, r in results.items():
                    assert _rows(r.table) == truth[q], (n, seed, budget, mode, k)
                    charged = sessions[k].resident_bytes + OptimizedCertSkip.RESERVE
                    assert charged <= budget, (k, charged, budget)
                    peak[k] = max(peak[k], charged)
                    checked += 1
                a, b = results['cache_lookup_fresh'].stats, results['cache_lookup_reused'].stats
                assert (a.row_groups_skipped, a.estimated_bytes_skipped) == (b.row_groups_skipped, b.estimated_bytes_skipped)
            fresh, reused = sessions['cache_lookup_fresh'], sessions['cache_lookup_reused']
            assert fresh.refresh_count == reused.refresh_count
            assert fresh.resident_bytes == reused.resident_bytes
        finally:
            for s in sessions.values():
                s.close()
        out.append(dict(rows=n, seed=seed, budget_bytes=budget, mode=mode, queries=len(stream),
                        refreshes=fresh.refresh_count, peak_charged_bytes=peak))
        print(n, seed, budget, mode, 'ok', flush=True)
    args.output.parent.mkdir(parents=True, exist_ok=True)
    args.output.write_text(json.dumps(dict(
        checked_queries=checked, cases=len(out), variants=list(VARIANTS), all_correct=True,
        all_charged_budgets_pass=True, fresh_and_reused_decisions_identical=True,
        seconds=round(perf_counter() - started, 1), python=sys.version.split()[0],
        platform=platform.platform(), pyarrow=pa.__version__, duckdb=duckdb.__version__,
        memory_scope='Charged = published resident proof/decision state + 512-byte reserve; not process RSS.',
        per_case=out), indent=2) + '\n')
    print('DONE', checked, 'queries checked', flush=True)


if __name__ == '__main__':
    main()
