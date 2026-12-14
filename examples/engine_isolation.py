"""Engine-isolation comparison: separate pruning from decoding/executor cost.

  A   native DuckDB read_parquet on the full file (reused connection), same SQL
  B   pyarrow ParquetFile.read_row_groups(surviving groups) -> the same SQL in DuckDB
      over the Arrow table; surviving = groups not excluded by min/max or certificates
      (native planner with the trained Phase 3 index)
  B'  B without pruning: all row groups
  C   CertSkip native execution (execute_fast, certificates on) for reference
B' - A isolates decode/executor differences (pyarrow decode + DuckDB on Arrow vs
DuckDB's own scan); B' - B is the pruning gain with the executor held fixed.
Interleaved, seeded shuffle per repetition; every result checked against A.
"""
import argparse
import csv
import json
import random
import statistics
import sys
from pathlib import Path
from time import perf_counter

import duckdb
import pyarrow.parquet as pq

from certskip import _native
from certskip.engine import _version
from certskip.experiments import _rows
from certskip.phase3 import ReaderPool, execute_fast, pack_phase3, prepare_phase3
from examples.phase3_scalability import real_nyc_workload, scale_workload

sys.path.insert(0, str(Path(__file__).parent))
from manifest_util import write_manifest  # noqa: E402


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument('--output', required=True, type=Path)
    p.add_argument('--repeats', type=int, default=5)
    p.add_argument('--budget', type=int, default=98304)
    a = p.parse_args()
    root = a.output.resolve()
    root.mkdir(parents=True, exist_ok=False)
    sets = [(f'synth_{s}', Path(f'data/phase3-scale-final/synth_{s}.parquet').resolve(), 'scale')
            for s in ('100MB', '500MB', '1GB')]
    sets.append(('nyc_taxi', Path('data/real/nyc_taxi_60rg.parquet').resolve(), 'nyc'))
    rows, plans, t0 = [], [], perf_counter()
    for label, path, kind in sets:
        w, queries = scale_workload() if kind == 'scale' else real_nyc_workload(path)
        queries = list(queries)
        grouped, gb, *_ = prepare_phase3([str(path)], w, candidate_limit=1000,
                                         candidate_strategy='queries' if kind == 'scale' else 'refined')
        index, _ = pack_phase3(grouped, gb, a.budget, native_lookup=True, compiled_selection=True)
        pf = pq.ParquetFile(path)
        n = pf.num_row_groups
        surviving = {}
        with open(path, 'rb') as h:
            ver, rd = _version(h), _native.Reader(h.fileno())
            for q in queries:
                s, _ = rd.plan_indexed(str(path), ver, q.to_dict(), index._native_idx)
                surviving[q] = sorted(s)
        for qi, q in enumerate(queries):
            plans.append(dict(dataset=label, query_id=qi, row_groups=n, surviving=len(surviving[q])))
        con = duckdb.connect()
        con.execute(f"CREATE VIEW full_file AS SELECT * FROM read_parquet('{path}')")
        truth = {q: _rows(con.execute('SELECT * FROM full_file WHERE ' + q.sql()).fetch_arrow_table()) for q in queries}
        pool = ReaderPool(max_bytes=4 << 20)

        def via_arrow(groups, q):
            tbl = pf.read_row_groups(groups) if groups else pf.schema_arrow.empty_table()
            con.register('arrow_input', tbl)
            try:
                return con.execute('SELECT * FROM arrow_input WHERE ' + q.sql()).fetch_arrow_table()
            finally:
                con.unregister('arrow_input')

        def run(v, q):
            if v == 'A_duckdb_full':
                return con.execute('SELECT * FROM full_file WHERE ' + q.sql()).fetch_arrow_table()
            if v == 'B_pruned_arrow':
                return via_arrow(surviving[q], q)
            if v == 'Bprime_all_arrow':
                return via_arrow(list(range(n)), q)
            return execute_fast([path], q, index, reader_pool=pool).table

        variants = ['A_duckdb_full', 'B_pruned_arrow', 'Bprime_all_arrow', 'C_certskip_native']
        for v in variants:
            run(v, queries[0])
        for rep in range(1, a.repeats + 1):
            order = variants[:]
            random.Random(31 * rep + len(label)).shuffle(order)
            for v in order:
                for qi, q in enumerate(queries):
                    s0 = perf_counter()
                    tbl = run(v, q)
                    wall = perf_counter() - s0
                    assert _rows(tbl) == truth[q], (label, v, qi)
                    rows.append(dict(dataset=label, variant=v, repetition=rep, query_id=qi, wall_seconds=wall,
                                     result_rows=tbl.num_rows))
        con.close()
        print('done', label, f'{perf_counter() - t0:.0f}s', flush=True)
    with (root / 'queries.csv').open('w', newline='') as f:
        wr = csv.DictWriter(f, fieldnames=list(rows[0]))
        wr.writeheader()
        wr.writerows(rows)
    with (root / 'plans.csv').open('w', newline='') as f:
        wr = csv.DictWriter(f, fieldnames=list(plans[0]))
        wr.writeheader()
        wr.writerows(plans)
    summary = []
    for label, *_ in sets:
        pr = [x for x in plans if x['dataset'] == label]
        rec = dict(dataset=label, pruned_pct=100 * (1 - sum(x['surviving'] for x in pr) / sum(x['row_groups'] for x in pr)))
        for v in ('A_duckdb_full', 'B_pruned_arrow', 'Bprime_all_arrow', 'C_certskip_native'):
            ws = sorted(r['wall_seconds'] for r in rows if r['dataset'] == label and r['variant'] == v)
            rec[f'{v}_p50_ms'] = statistics.median(ws) * 1e3
            rec[f'{v}_p95_ms'] = ws[min(len(ws) - 1, int(round(0.95 * (len(ws) - 1))))] * 1e3
            rec[f'{v}_mean_ms'] = statistics.fmean(ws) * 1e3
        rec['executor_gap_Bprime_minus_A_ms'] = rec['Bprime_all_arrow_mean_ms'] - rec['A_duckdb_full_mean_ms']
        rec['pruning_gain_Bprime_minus_B_ms'] = rec['Bprime_all_arrow_mean_ms'] - rec['B_pruned_arrow_mean_ms']
        rec['net_B_minus_A_ms'] = rec['B_pruned_arrow_mean_ms'] - rec['A_duckdb_full_mean_ms']
        summary.append(rec)
    with (root / 'summary.csv').open('w', newline='') as f:
        wr = csv.DictWriter(f, fieldnames=list(summary[0]))
        wr.writeheader()
        wr.writerows(summary)
    write_manifest(root, inputs=[s[1] for s in sets], repeats=a.repeats, budget=a.budget,
                   checked_queries=len(rows), all_correct=True, seconds=perf_counter() - t0)
    print(json.dumps(summary, indent=1))


if __name__ == '__main__':
    main()
