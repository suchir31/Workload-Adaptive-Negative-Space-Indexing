"""Phase D scalability & real-world study: 100 MB, 1 GB, 5 GB synthetic + NYC Taxi Parquet.

Supports macOS (F_NOCACHE hint, proc_pid_rusage physical disk I/O) and Linux
(/proc/self/io physical/logical I/O, fadvise hint, optional /proc/sys/vm/drop_caches).
Runs >= 5 repetitions and verifies every timed query against native DuckDB row multisets.
"""
import argparse
import csv
import hashlib
import json
import os
from pathlib import Path
import random
import sys
from time import perf_counter

import duckdb
import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq

from certskip import Interval as I, Region as R, Workload, execute, execute_fast, execute_sql
from certskip.experiments import _rows
from certskip.optimized import pack as pack_p2, prepare as prepare_p2
from certskip.phase3 import ReaderPool, pack_phase3, prepare_phase3
from certskip.sysmetrics import (
    capture_io,
    delta_io,
    platform_capabilities,
    try_drop_linux_page_cache,
)


def save_csv(path, rows):
    if rows:
        with Path(path).open("w", newline="") as f:
            w = csv.DictWriter(f, fieldnames=list(rows[0]))
            w.writeheader()
            w.writerows(rows)


def generate_scale_parquet(path, total_rows, group_size, seed=71):
    path = Path(path)
    if path.exists():
        return path.resolve()
    path.parent.mkdir(parents=True, exist_ok=True)
    rng = np.random.default_rng(seed)
    groups = total_rows // group_size
    writer = None
    t0 = perf_counter()
    for g in range(groups):
        x = rng.integers(0, 1000, size=group_size, dtype=np.int64)
        if g % 5 == 0:
            y = rng.integers(0, 1000, size=group_size, dtype=np.int64)
        else:
            y = x.copy()
        cols = {"x": x, "y": y}
        for k in range(10):
            cols[f"v{k}"] = rng.integers(0, 10**9, size=group_size, dtype=np.int64)
        tbl = pa.table(cols)
        if writer is None:
            writer = pq.ParquetWriter(path, tbl.schema, compression="snappy")
        writer.write_table(tbl)
    writer.close()
    print(f"Generated {path.name}: {path.stat().st_size / 1e6:.1f} MB in {perf_counter()-t0:.1f}s", flush=True)
    return path.resolve()


def scale_workload(seed=71):
    rng = random.Random(seed)
    # 12 off-diagonal boxes in [0, 1000)^2 for training; strictly disjoint sub-boxes for evaluation.
    train_qs = []
    eval_qs = []
    for k in range(8):
        x0 = 40 + k * 90
        y0 = 540 + ((k * 45) % 360)
        q_train = R.of(x=I(x0, x0 + 12), y=I(y0, y0 + 12))
        q_eval = R.of(x=I(x0 + 2, x0 + 6), y=I(y0 + 2, y0 + 6))
        train_qs.append(q_train)
        eval_qs.append(q_eval)
    assert not (set(train_qs) & set(eval_qs))
    w = Workload()
    for _ in range(160):
        w.observe(rng.choice(train_qs))
    return w, eval_qs


def real_nyc_workload(path):
    conn = duckdb.connect()
    conn.read_parquet([str(path)]).create_view("certskip_input")
    routes = conn.execute("""
        SELECT PULocationID, DOLocationID, COUNT(*) AS c
        FROM certskip_input
        WHERE PULocationID BETWEEN 1 AND 263 AND DOLocationID BETWEEN 1 AND 263
        GROUP BY 1, 2
        HAVING c BETWEEN 5 AND 50
        ORDER BY PULocationID, DOLocationID
        LIMIT 8
    """).fetchall()
    conn.close()
    train_qs = [R.of(PULocationID=I.eq(int(pu)), DOLocationID=I.eq(int(do))) for pu, do, _ in routes]
    eval_qs = [
        R.of(PULocationID=I.eq(int(pu)), DOLocationID=I.eq(int(do)), VendorID=I.eq(2))
        for pu, do, _ in routes
    ]
    assert not (set(train_qs) & set(eval_qs))
    w = Workload()
    for q in train_qs:
        w.observe(q, 20)
    return w, eval_qs


def duck_truth(path, queries):
    conn = duckdb.connect()
    conn.read_parquet([str(path)]).create_view("certskip_input")
    out = {}
    for q in dict.fromkeys(queries):
        out[q] = _rows(conn.execute("SELECT * FROM certskip_input WHERE " + q.sql()).fetch_arrow_table())
    conn.close()
    return out


def run_dataset(label, path, w, queries, budget, repeats, out_queries, out_builds, out_io, skip_p2_on_huge=False):
    path = Path(path).resolve()
    file_bytes = path.stat().st_size
    num_groups = pq.ParquetFile(path).num_row_groups
    truth = duck_truth(path, queries)

    # Build Phase 3 index
    t0 = perf_counter()
    grouped, gb, _, _, metrics = prepare_phase3([str(path)], w, candidate_limit=48, candidate_strategy="queries")
    t_prep = perf_counter() - t0
    t1 = perf_counter()
    ix_p3, _ = pack_phase3(grouped, gb, budget, native_lookup=True, compiled_selection=True)
    t_pack = perf_counter() - t1
    assert ix_p3.memory_bytes <= budget
    out_builds.append(dict(
        dataset=label, file_bytes=file_bytes, num_groups=num_groups,
        policy="phase3_native", budget_bytes=budget, proofs=len(ix_p3),
        index_bytes=ix_p3.memory_bytes, prep_seconds=t_prep,
        select_seconds=t_pack, build_seconds=t_prep + t_pack,
    ))

    # Build Phase 2 compiled index (for comparison on <= 1 GB)
    ix_p2 = None
    if not skip_p2_on_huge:
        t0 = perf_counter()
        cs, bs, *_ = prepare_p2([str(path)], w, 48, "queries")
        t_p2_prep = perf_counter() - t0
        t1 = perf_counter()
        ix_p2, _ = pack_p2(cs, bs, budget, compiled=True)
        t_p2_pack = perf_counter() - t1
        assert ix_p2.memory_bytes <= budget
        out_builds.append(dict(
            dataset=label, file_bytes=file_bytes, num_groups=num_groups,
            policy="phase2_compiled", budget_bytes=budget, proofs=len(ix_p2),
            index_bytes=ix_p2.memory_bytes, prep_seconds=t_p2_prep,
            select_seconds=t_p2_pack, build_seconds=t_p2_prep + t_p2_pack,
        ))

    pool_cached = ReaderPool(max_bytes=4 * 1024 * 1024, nocache=False)
    conn_sess = duckdb.connect()
    conn_sess.read_parquet([str(path)]).create_view("certskip_input")

    variants = ["native_duckdb_session", "native_duckdb_fresh", "phase3_native"]
    if not skip_p2_on_huge:
        variants += ["ordinary_adapter", "phase2_compiled"]

    # Warmup
    execute_fast([path], queries[0], ix_p3, reader_pool=pool_cached)
    conn_sess.execute("SELECT * FROM certskip_input WHERE " + queries[0].sql()).fetch_arrow_table()
    execute_sql([path], "SELECT * FROM certskip_input WHERE " + queries[0].sql())
    if not skip_p2_on_huge:
        execute([path], queries[0], None)
        execute([path], queries[0], ix_p2)

    # Cached condition
    for rep in range(1, repeats + 1):
        for vname in variants:
            io_before = capture_io()
            for qi, q in enumerate(queries):
                t0 = perf_counter()
                if vname == "native_duckdb_session":
                    tbl = conn_sess.execute("SELECT * FROM certskip_input WHERE " + q.sql()).fetch_arrow_table()
                    sk, rd_c, est_sk, est_rd = 0, num_groups, 0, file_bytes
                elif vname == "native_duckdb_fresh":
                    tbl = execute_sql([path], "SELECT * FROM certskip_input WHERE " + q.sql())
                    sk, rd_c, est_sk, est_rd = 0, num_groups, 0, file_bytes
                elif vname == "ordinary_adapter":
                    res = execute([path], q, None)
                    tbl = res.table
                    sk, rd_c = res.stats.row_groups_skipped, res.stats.row_groups_read
                    est_sk, est_rd = res.stats.estimated_bytes_skipped, res.stats.estimated_bytes_read
                elif vname == "phase2_compiled":
                    res = execute([path], q, ix_p2)
                    tbl = res.table
                    sk, rd_c = res.stats.row_groups_skipped, res.stats.row_groups_read
                    est_sk, est_rd = res.stats.estimated_bytes_skipped, res.stats.estimated_bytes_read
                else:
                    res = execute_fast([path], q, ix_p3, reader_pool=pool_cached)
                    tbl = res.table
                    sk, rd_c = res.stats.row_groups_skipped, res.stats.row_groups_read
                    est_sk, est_rd = res.stats.estimated_bytes_skipped, res.stats.estimated_bytes_read
                elapsed = perf_counter() - t0
                assert _rows(tbl) == truth[q]
                out_queries.append(dict(
                    dataset=label, file_bytes=file_bytes, cache_condition="cached",
                    repetition=rep, query_id=qi, policy=vname, wall_seconds=elapsed,
                    row_groups_skipped=sk, row_groups_read=rd_c,
                    estimated_bytes_skipped=est_sk, estimated_bytes_read=est_rd,
                    correct=True,
                ))
            io_after = capture_io()
            d = delta_io(io_before, io_after)
            out_io.append(dict(
                dataset=label, file_bytes=file_bytes, cache_condition="cached",
                repetition=rep, policy=vname, **d,
            ))

    conn_sess.close()

    # Cache-bypass hint / Linux drop_caches condition (honestly labeled!)
    drop_info = try_drop_linux_page_cache()
    hint_label = (
        "verified_linux_drop_caches" if drop_info.get("dropped")
        else ("os_cache_bypass_hint_f_nocache" if sys.platform == "darwin" else "os_cache_bypass_hint_fadvise")
    )
    for rep in range(1, repeats + 1):
        for vname, indexed in [("phase3_native_nocache", True), ("phase3_noindex_nocache", False)]:
            # Fresh ReaderPool with nocache=True per rep so file is reopened with F_NOCACHE/DONTNEED
            pool_nc = ReaderPool(max_bytes=4 * 1024 * 1024, nocache=True)
            io_before = capture_io()
            for qi, q in enumerate(queries):
                if drop_info.get("dropped"):
                    try_drop_linux_page_cache()
                t0 = perf_counter()
                res = execute_fast([path], q, ix_p3 if indexed else None, reader_pool=pool_nc, nocache=True)
                elapsed = perf_counter() - t0
                assert _rows(res.table) == truth[q]
                out_queries.append(dict(
                    dataset=label, file_bytes=file_bytes, cache_condition=hint_label,
                    repetition=rep, query_id=qi, policy=vname, wall_seconds=elapsed,
                    row_groups_skipped=res.stats.row_groups_skipped,
                    row_groups_read=res.stats.row_groups_read,
                    estimated_bytes_skipped=res.stats.estimated_bytes_skipped,
                    estimated_bytes_read=res.stats.estimated_bytes_read,
                    correct=True,
                ))
            io_after = capture_io()
            d = delta_io(io_before, io_after)
            out_io.append(dict(
                dataset=label, file_bytes=file_bytes, cache_condition=hint_label,
                repetition=rep, policy=vname, **d,
            ))

    print(f"Completed Phase D dataset {label} ({file_bytes/1e6:.1f} MB)", flush=True)


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--output", default="results/phase3-study")
    p.add_argument("--data-dir", default="data/phase3-scale")
    p.add_argument("--repeats", type=int, default=5)
    p.add_argument("--budget", type=int, default=98304)
    p.add_argument("--include-5gb", action="store_true", default=False)
    args = p.parse_args()
    if args.repeats < 5:
        raise ValueError("Phase 3 requires at least 5 repetitions")

    root = Path(args.output).resolve()
    root.mkdir(parents=True, exist_ok=True)
    data_dir = Path(args.data_dir).resolve()
    started = perf_counter()

    out_queries, out_builds, out_io = [], [], []
    w_scale, q_scale = scale_workload(71)

    datasets = [
        ("synth_10MB", generate_scale_parquet(data_dir / "synth_10MB.parquet", 125_000, 12_500, 71), w_scale, q_scale, False),
        ("synth_100MB", generate_scale_parquet(data_dir / "synth_100MB.parquet", 1_250_000, 50_000, 71), w_scale, q_scale, False),
        ("synth_500MB", generate_scale_parquet(data_dir / "synth_500MB.parquet", 6_250_000, 125_000, 71), w_scale, q_scale, False),
        ("synth_1GB", generate_scale_parquet(data_dir / "synth_1GB.parquet", 12_500_000, 100_000, 71), w_scale, q_scale, False),
    ]
    if args.include_5gb:
        datasets.append(
            ("synth_5GB", generate_scale_parquet(data_dir / "synth_5GB.parquet", 62_500_000, 250_000, 71), w_scale, q_scale, True)
        )

    nyc_path = Path("data/real/nyc_taxi_60rg.parquet")
    if nyc_path.exists():
        w_nyc, q_nyc = real_nyc_workload(nyc_path)
        datasets.append(("real_nyc_taxi", nyc_path.resolve(), w_nyc, q_nyc, False))

    for label, path, w, qs, skip_p2 in datasets:
        run_dataset(label, path, w, qs, args.budget, args.repeats, out_queries, out_builds, out_io, skip_p2_on_huge=skip_p2)
        save_csv(root / "phase_d_queries.csv", out_queries)
        save_csv(root / "phase_d_builds.csv", out_builds)
        save_csv(root / "phase_d_io.csv", out_io)

    (root / "manifest-scalability.json").write_text(json.dumps({
        "arguments": vars(args),
        "seconds": perf_counter() - started,
        "platform": platform_capabilities(),
        "linux_drop_caches": try_drop_linux_page_cache(),
        "source_sha256": {
            str(p): hashlib.sha256(p.read_bytes()).hexdigest()
            for p in [Path("certskip/phase3.py"), Path("certskip/sysmetrics.py"), Path("examples/phase3_scalability.py")]
        },
    }, indent=2))
    print("DONE phase3_scalability", round(perf_counter() - started, 2), "s", flush=True)


if __name__ == "__main__":
    main()
