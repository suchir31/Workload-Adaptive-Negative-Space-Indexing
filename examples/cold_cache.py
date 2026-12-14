"""Cold-cache benchmark (macOS): certificates off / on / native DuckDB.

Before every (dataset, variant, repetition) block the OS page cache is purged with
`sudo purge` (only when --purge is given), so each variant starts cold. Within a block
the queries run in order: the first query is fully cold; later ones may hit pages the
block itself brought in. Readers and DuckDB connections are opened per query, so footers
are re-read. Indexes are built once, warm, before timing.

Datasets: NYC Taxi (high-coverage historical rare routes, as final_nyc_taxi 'high') and
the 1 GB synthetic file with its covered workload (phase3_scalability.scale_workload).
Reported: per-query and per-block wall time, compressed bytes read and skipped (planner
statistics; DuckDB rows report the file's total as its scan upper bound is unknown), and
process physical disk reads per block (proc_pid_rusage), which also shows whether the
purge took effect. Every result is checked against DuckDB.
"""
import argparse
import csv
import json
import random
import statistics
import subprocess
import sys
from pathlib import Path
from time import perf_counter

import duckdb
import pyarrow.parquet as pq

from certskip import execute_sql
from certskip.experiments import _rows
from certskip.phase3 import NativeIndexWrapper, execute_fast, pack_phase3, prepare_phase3
from certskip.sysmetrics import capture_io, delta_io
from examples.phase3_scalability import real_nyc_workload, scale_workload

sys.path.insert(0, str(Path(__file__).parent))
from manifest_util import write_manifest  # noqa: E402


def datasets(a):
    nyc = Path(a.nyc).resolve()
    w, high = real_nyc_workload(nyc)
    big = Path(a.big).resolve()
    sw, sq = scale_workload()
    return [('nyc_high', nyc, w, list(high)), ('synth_1GB_covered', big, sw, list(sq))]


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument('--output', required=True, type=Path)
    p.add_argument('--nyc', default='data/real/nyc_taxi_60rg.parquet')
    p.add_argument('--big', default='data/phase3-scale-final/synth_1GB.parquet')
    p.add_argument('--repeats', type=int, default=5)
    p.add_argument('--budget', type=int, default=98304)
    g = p.add_mutually_exclusive_group(required=True)
    g.add_argument('--purge', action='store_true', help='run `sudo purge` before every block')
    g.add_argument('--no-purge', action='store_true', help='dry run (warm); not a cold result')
    a = p.parse_args()
    root = a.output.resolve()
    root.mkdir(parents=True, exist_ok=False)
    t0 = perf_counter()
    rows, blocks, builds, meta = [], [], [], {}
    for label, path, w, queries in datasets(a):
        s0 = perf_counter()
        grouped, gb, *_ = prepare_phase3([str(path)], w, candidate_limit=1000, candidate_strategy='refined')
        index, _ = pack_phase3(grouped, gb, a.budget, native_lookup=True, compiled_selection=True)
        builds.append(dict(dataset=label, seconds=perf_counter() - s0, proofs=len(index),
                           index_bytes=index.memory_bytes))
        md = pq.ParquetFile(path).metadata
        total_bytes = sum(md.row_group(i).total_byte_size for i in range(md.num_row_groups))
        comp_bytes = sum(md.row_group(i).column(c).total_compressed_size
                         for i in range(md.num_row_groups) for c in range(md.num_columns))
        meta[label] = dict(path=str(path), row_groups=md.num_row_groups, queries=[q.to_dict() for q in queries],
                           compressed_bytes=comp_bytes, uncompressed_bytes=total_bytes)
        truth = {q: _rows(execute_sql([path], 'SELECT * FROM certskip_input WHERE ' + q.sql())) for q in queries}
        empty = NativeIndexWrapper()

        def run(v, q):
            if v == 'duckdb':
                with duckdb.connect() as c:
                    return c.execute(f"SELECT * FROM read_parquet('{path}') WHERE " + q.sql()).fetch_arrow_table(), None
            r = execute_fast([path], q, index if v == 'certs_on' else empty)  # no reader pool: footer re-read
            return r.table, r.stats

        variants = ['certs_off', 'certs_on', 'duckdb']
        for rep in range(1, a.repeats + 1):
            order = variants[:]
            random.Random(7919 * rep + len(label)).shuffle(order)
            for v in order:
                purge_s = None
                if a.purge:
                    ps = perf_counter()
                    subprocess.run(['sudo', 'purge'], check=True)
                    purge_s = perf_counter() - ps
                io0 = capture_io()
                b0 = perf_counter()
                walls = []
                for qi, q in enumerate(queries):
                    q0 = perf_counter()
                    table, st = run(v, q)
                    wall = perf_counter() - q0
                    assert _rows(table) == truth[q], (label, v, qi)
                    walls.append(wall)
                    rows.append(dict(dataset=label, variant=v, repetition=rep, query_id=qi, first_in_block=qi == 0,
                                     wall_seconds=wall, result_rows=table.num_rows,
                                     row_groups_read=st.row_groups_read if st else None,
                                     row_groups_skipped=st.row_groups_skipped if st else None,
                                     compressed_bytes_read=st.estimated_bytes_read if st else None,
                                     compressed_bytes_skipped=st.estimated_bytes_skipped if st else None))
                block_s = perf_counter() - b0
                io = delta_io(io0, capture_io())
                blocks.append(dict(dataset=label, variant=v, repetition=rep, purged=a.purge, purge_seconds=purge_s,
                                   block_seconds=block_s, first_query_seconds=walls[0], queries=len(walls),
                                   physical_read_bytes=io['physical_read_bytes'],
                                   logical_read_bytes=io['logical_read_bytes']))
        print('done', label, f'{perf_counter() - t0:.0f}s', flush=True)

    def save(name, data):
        with (root / name).open('w', newline='') as f:
            wr = csv.DictWriter(f, fieldnames=list(data[0]))
            wr.writeheader()
            wr.writerows(data)
    save('queries.csv', rows)
    save('blocks.csv', blocks)
    save('builds.csv', builds)
    summary = []
    for label in meta:
        for v in ('certs_off', 'certs_on', 'duckdb'):
            rs = [r for r in rows if r['dataset'] == label and r['variant'] == v]
            bs = [b for b in blocks if b['dataset'] == label and b['variant'] == v]
            walls = sorted(r['wall_seconds'] for r in rs)
            first = [b['first_query_seconds'] for b in bs]
            rec = dict(dataset=label, variant=v, samples=len(rs), blocks=len(bs),
                       p50_ms=statistics.median(walls) * 1e3,
                       p95_ms=walls[min(len(walls) - 1, int(round(0.95 * (len(walls) - 1))))] * 1e3,
                       first_query_p50_ms=statistics.median(first) * 1e3,
                       block_seconds_median=statistics.median(b['block_seconds'] for b in bs),
                       physical_read_mb_per_block_median=statistics.median(b['physical_read_bytes'] for b in bs) / 1e6)
            if v != 'duckdb':
                rec.update(compressed_mb_read_per_query=statistics.fmean(r['compressed_bytes_read'] for r in rs) / 1e6,
                           compressed_mb_skipped_per_query=statistics.fmean(r['compressed_bytes_skipped'] for r in rs) / 1e6,
                           row_groups_skipped_pct=100 * statistics.fmean(
                               r['row_groups_skipped'] / (r['row_groups_skipped'] + r['row_groups_read']) for r in rs))
            summary.append(rec)
    keys = list(dict.fromkeys(k for s in summary for k in s))
    with (root / 'summary.csv').open('w', newline='') as f:
        wr = csv.DictWriter(f, fieldnames=keys)
        wr.writeheader()
        wr.writerows(summary)
    write_manifest(root, inputs=[Path(m['path']) for m in meta.values()], purged=a.purge, repeats=a.repeats,
                   budget=a.budget, datasets=meta, seconds=perf_counter() - t0, checked_queries=len(rows),
                   all_correct=True, builds=builds,
                   cold_method='sudo purge before every (dataset, variant, repetition) block' if a.purge
                   else 'DRY RUN: no purge, warm cache')
    print(json.dumps(summary, indent=1))


if __name__ == '__main__':
    main()
