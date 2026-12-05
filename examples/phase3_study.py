"""Reproducible Phase 3 experiments for Phases A (Execution), B (Adaptive), and C (Correlation).

All timed queries are checked against native DuckDB SQL as row multisets.
Runs >= 5 repetitions and preserves every positive, neutral, and negative outcome.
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

import duckdb
import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq

from certskip import (
    CertSkip,
    CompiledIndex,
    Interval as I,
    OptimizedCertSkip,
    Phase3CertSkip,
    Region as R,
    Workload,
    _native,
    execute,
    execute_fast,
    execute_sql,
)
from certskip.engine import _version, _stats_exclude
from certskip.experiments import _rows, generate_dataset
from certskip.optimized import pack as pack_p2, prepare as prepare_p2
from certskip.phase3 import ReaderPool, pack_phase3, prepare_phase3
from certskip.sysmetrics import platform_capabilities
from examples.optimization_study import data_file, diverse
from examples.selection_experiments import templates, workload


def save_csv(path, rows):
    if rows:
        with Path(path).open("w", newline="") as f:
            w = csv.DictWriter(f, fieldnames=list(rows[0]))
            w.writeheader()
            w.writerows(rows)


def duck_truth(path, queries):
    conn = duckdb.connect()
    conn.read_parquet([str(path)]).create_view("certskip_input")
    out = {}
    for q in dict.fromkeys(queries):
        tbl = conn.execute("SELECT * FROM certskip_input WHERE " + q.sql()).fetch_arrow_table()
        out[q] = _rows(tbl)
    conn.close()
    return out


def make_phase3_dataset(root, name, mode, rows=1_000_000, groups=100, seed=71, wide=False):
    path = Path(root) / f"{name}.parquet"
    if path.exists():
        return path.resolve()
    path.parent.mkdir(parents=True, exist_ok=True)
    rng = np.random.default_rng(seed)
    gsize = rows // groups
    writer = None
    for g in range(groups):
        if mode == "dense_random":
            x = rng.integers(0, 100, size=gsize, dtype=np.int64)
            y = rng.integers(0, 100, size=gsize, dtype=np.int64)
        elif mode == "sparse_random":
            x = rng.integers(0, 5000, size=gsize, dtype=np.int64)
            y = rng.integers(0, 5000, size=gsize, dtype=np.int64)
        elif mode == "partially_correlated":
            x = rng.integers(0, 100, size=gsize, dtype=np.int64)
            if g % 2 == 0:
                noise = rng.integers(-3, 4, size=gsize, dtype=np.int64)
                y = np.clip(x + noise, 0, 99)
            else:
                y = rng.integers(0, 100, size=gsize, dtype=np.int64)
        elif mode == "strongly_correlated":
            x = rng.integers(0, 100, size=gsize, dtype=np.int64)
            y = rng.integers(0, 100, size=gsize, dtype=np.int64) if g % 5 == 0 else x.copy()
        else:
            raise ValueError(mode)
        cols = {"x": x, "y": y}
        if wide:
            for k in range(10):
                cols[f"v{k}"] = rng.integers(0, 10**9, size=gsize, dtype=np.int64)
        tbl = pa.table(cols)
        if writer is None:
            writer = pq.ParquetWriter(path, tbl.schema, compression="snappy")
        writer.write_table(tbl)
    writer.close()
    return path.resolve()


def phase_a_profile(args, root):
    """Profile every execution stage across original, Phase 2, Phase 3, and native DuckDB."""
    rows = []
    files = [
        ("narrow_1M", data_file(root, 1_000_000, 71, "correlated")),
        ("wide_100MB", make_phase3_dataset(root, "wide-1M-100MB", "strongly_correlated", 1_000_000, 100, 71, wide=True)),
    ]
    w, queries = diverse(71)
    for label, path in files:
        truth = duck_truth(path, queries)
        cs, bs, *_ = prepare_p2([str(path)], w, 48, "merged")
        ix_orig, _ = pack_p2(cs, bs, 98304, compiled=False)
        ix_p2, _ = pack_p2(cs, bs, 98304, compiled=True)
        grouped, gb, *_ = prepare_phase3([str(path)], w, 48, "merged")
        ix_p3, _ = pack_phase3(grouped, gb, 98304, compiled_selection=True)
        pool = ReaderPool(max_bytes=2 * 1024 * 1024)

        conn_sess = duckdb.connect()
        conn_sess.read_parquet([str(path)]).create_view("certskip_input")

        # Warmups
        execute([path], queries[0], ix_orig)
        execute([path], queries[0], ix_p2)
        execute_fast([path], queries[0], ix_p3, reader_pool=pool)
        execute_sql([path], "SELECT * FROM certskip_input WHERE " + queries[0].sql())
        conn_sess.execute("SELECT * FROM certskip_input WHERE " + queries[0].sql()).fetch_arrow_table()

        for rep in range(1, args.repeats + 1):
            for qi, q in enumerate(queries):
                # 1. Original and Phase 2 stage breakdown
                for pname, ix in [("original", ix_orig), ("phase2_compiled", ix_p2)]:
                    t0 = perf_counter()
                    with open(path, "rb") as h:
                        ver = _version(h)
                        t1 = perf_counter()
                        pf = pq.ParquetFile(h)
                        rd = _native.Reader(h.fileno())
                        t2 = perf_counter()
                        cert = ix.matching_groups(str(path), ver, q)
                        t3 = perf_counter()
                        surv = []
                        for g in range(pf.num_row_groups):
                            if not _stats_exclude(pf.metadata.row_group(g), q) and g not in cert:
                                surv.append(g)
                        t4 = perf_counter()
                        tbls = [rd.read_row_group(g) for g in surv]
                        t5 = perf_counter()
                        schema = pf.schema_arrow
                        batches = [b for tb in tbls for b in tb.to_batches(max_chunksize=65536)]
                        stream = pa.RecordBatchReader.from_batches(schema, batches)
                        with duckdb.connect() as c:
                            c.register("certskip_input", stream)
                            out = c.execute("SELECT * FROM certskip_input WHERE " + q.sql()).fetch_arrow_table().cast(schema)
                        t6 = perf_counter()
                    assert _rows(out) == truth[q]
                    rows.append(dict(
                        dataset=label, repetition=rep, query_id=qi, policy=pname,
                        open_ms=1000 * (t1 - t0), meta_ms=1000 * (t2 - t1),
                        lookup_ms=1000 * (t3 - t2), stats_ms=1000 * (t4 - t3),
                        read_ms=1000 * (t5 - t4), exec_filter_ms=1000 * (t6 - t5),
                        total_ms=1000 * (t6 - t0),
                        row_groups_skipped=100 - len(surv), row_groups_read=len(surv),
                    ))

                # 2. Phase 3 native breakdown
                t0 = perf_counter()
                with pool.acquire([str(path)]) as snaps:
                    t1 = perf_counter()
                    p, v, rd = snaps[0]
                    out, st = rd.execute_indexed(p, v, q.to_dict(), ix_p3._native_idx, True)
                    t2 = perf_counter()
                assert _rows(out) == truth[q]
                rows.append(dict(
                    dataset=label, repetition=rep, query_id=qi, policy="phase3_native",
                    open_ms=1000 * (t1 - t0), meta_ms=0.0,
                    lookup_ms=1000 * st.planning_seconds, stats_ms=0.0,
                    read_ms=1000 * st.read_seconds, exec_filter_ms=1000 * st.filter_seconds,
                    total_ms=1000 * (t2 - t0),
                    row_groups_skipped=st.row_groups_skipped, row_groups_read=st.row_groups_read,
                ))

                # 3. Native DuckDB fresh & session
                t0 = perf_counter()
                out_f = execute_sql([path], "SELECT * FROM certskip_input WHERE " + q.sql())
                t1 = perf_counter()
                assert _rows(out_f) == truth[q]
                rows.append(dict(
                    dataset=label, repetition=rep, query_id=qi, policy="native_duckdb_fresh",
                    open_ms=0.0, meta_ms=0.0, lookup_ms=0.0, stats_ms=0.0,
                    read_ms=0.0, exec_filter_ms=1000 * (t1 - t0), total_ms=1000 * (t1 - t0),
                    row_groups_skipped=0, row_groups_read=100,
                ))

                t0 = perf_counter()
                out_s = conn_sess.execute("SELECT * FROM certskip_input WHERE " + q.sql()).fetch_arrow_table()
                t1 = perf_counter()
                assert _rows(out_s) == truth[q]
                rows.append(dict(
                    dataset=label, repetition=rep, query_id=qi, policy="native_duckdb_session",
                    open_ms=0.0, meta_ms=0.0, lookup_ms=0.0, stats_ms=0.0,
                    read_ms=0.0, exec_filter_ms=1000 * (t1 - t0), total_ms=1000 * (t1 - t0),
                    row_groups_skipped=0, row_groups_read=100,
                ))
        conn_sess.close()
        save_csv(root / "phase_a_profile.csv", rows)
        print("phase_a_profile", label, "complete", flush=True)


def phase_a_lookup(args, root):
    """End-to-end lookup and compiled-size selection ablation vs unmodified native DuckDB."""
    rows = []
    build_rows = []
    for nrows in args.sizes:
        for seed in args.seeds:
            path = data_file(root, nrows, seed, "correlated")
            w, queries = diverse(seed)
            truth = duck_truth(path, queries)

            # Compare builds
            t0 = perf_counter()
            cs, bs, *_ = prepare_p2([str(path)], w, 48, "merged")
            t_p2_prep = perf_counter() - t0

            t0 = perf_counter()
            grouped, gb, *_ = prepare_phase3([str(path)], w, 48, "merged", screen_verify=True)
            t_p3_prep = perf_counter() - t0

            for budget in args.budgets:
                t0 = perf_counter()
                ix_orig, _ = pack_p2(cs, bs, budget, compiled=False)
                t_orig_pack = perf_counter() - t0

                t0 = perf_counter()
                ix_p2, _ = pack_p2(cs, bs, budget, compiled=True)
                t_p2_pack = perf_counter() - t0

                t0 = perf_counter()
                ix_p3_py, _ = pack_phase3(grouped, gb, budget, native_lookup=False, compiled_selection=True)
                t_p3py_pack = perf_counter() - t0

                t0 = perf_counter()
                ix_p3, _ = pack_phase3(grouped, gb, budget, native_lookup=True, compiled_selection=True)
                t_p3_pack = perf_counter() - t0

                for pname, ix, prep_s, pack_s in [
                    ("original", ix_orig, t_p2_prep, t_orig_pack),
                    ("phase2_compiled", ix_p2, t_p2_prep, t_p2_pack),
                    ("phase3_compiled_sel_py", ix_p3_py, t_p3_prep, t_p3py_pack),
                    ("phase3_native", ix_p3, t_p3_prep, t_p3_pack),
                ]:
                    assert ix.memory_bytes <= budget
                    build_rows.append(dict(
                        rows=nrows, seed=seed, budget_bytes=budget, policy=pname,
                        proofs=len(ix), index_bytes=ix.memory_bytes,
                        prep_seconds=prep_s, select_seconds=pack_s, build_seconds=prep_s + pack_s,
                    ))

                pool = ReaderPool(max_bytes=2 * 1024 * 1024)
                conn_sess = duckdb.connect()
                conn_sess.read_parquet([str(path)]).create_view("certskip_input")
                conn_1t = duckdb.connect()
                conn_1t.execute("SET threads=1")
                conn_1t.read_parquet([str(path)]).create_view("certskip_input")

                variants = [
                    "ordinary_adapter",
                    "original",
                    "phase2_compiled",
                    "phase3_compiled_sel_py",
                    "phase3_native_1t",
                    "phase3_native",
                    "native_duckdb_1t",
                    "native_duckdb_fresh",
                    "native_duckdb_session",
                ]

                # Warmups
                execute([path], queries[0], None)
                execute([path], queries[0], ix_orig)
                execute([path], queries[0], ix_p2)
                execute([path], queries[0], ix_p3_py)
                execute_fast([path], queries[0], ix_p3, reader_pool=pool, use_threads=True)
                execute_sql([path], "SELECT * FROM certskip_input WHERE " + queries[0].sql())
                conn_sess.execute("SELECT * FROM certskip_input WHERE " + queries[0].sql()).fetch_arrow_table()
                conn_1t.execute("SELECT * FROM certskip_input WHERE " + queries[0].sql()).fetch_arrow_table()

                for rep in range(1, args.repeats + 1):
                    for qi, q in enumerate(queries):
                        order = list(variants)
                        random.Random(seed + rep + qi).shuffle(order)
                        for vname in order:
                            t0 = perf_counter()
                            if vname == "ordinary_adapter":
                                res = execute([path], q, None)
                                tbl = res.table
                                sk, rd_c, ord_s, cert_s, bytes_sk, ib = (
                                    res.stats.row_groups_skipped, res.stats.row_groups_read,
                                    res.stats.row_groups_skipped_by_statistics, res.stats.row_groups_skipped_by_certificates,
                                    res.stats.estimated_bytes_skipped, 0,
                                )
                            elif vname in ("original", "phase2_compiled", "phase3_compiled_sel_py"):
                                ix = {"original": ix_orig, "phase2_compiled": ix_p2, "phase3_compiled_sel_py": ix_p3_py}[vname]
                                res = execute([path], q, ix)
                                tbl = res.table
                                sk, rd_c, ord_s, cert_s, bytes_sk, ib = (
                                    res.stats.row_groups_skipped, res.stats.row_groups_read,
                                    res.stats.row_groups_skipped_by_statistics, res.stats.row_groups_skipped_by_certificates,
                                    res.stats.estimated_bytes_skipped, ix.memory_bytes,
                                )
                            elif vname in ("phase3_native_1t", "phase3_native"):
                                res = execute_fast([path], q, ix_p3, reader_pool=pool, use_threads=(vname == "phase3_native"))
                                tbl = res.table
                                sk, rd_c, ord_s, cert_s, bytes_sk, ib = (
                                    res.stats.row_groups_skipped, res.stats.row_groups_read,
                                    res.stats.row_groups_skipped_by_statistics, res.stats.row_groups_skipped_by_certificates,
                                    res.stats.estimated_bytes_skipped, ix_p3.memory_bytes,
                                )
                            elif vname == "native_duckdb_fresh":
                                tbl = execute_sql([path], "SELECT * FROM certskip_input WHERE " + q.sql())
                                sk, rd_c, ord_s, cert_s, bytes_sk, ib = 0, 100, 0, 0, 0, 0
                            elif vname == "native_duckdb_session":
                                tbl = conn_sess.execute("SELECT * FROM certskip_input WHERE " + q.sql()).fetch_arrow_table()
                                sk, rd_c, ord_s, cert_s, bytes_sk, ib = 0, 100, 0, 0, 0, 0
                            else:  # native_duckdb_1t
                                tbl = conn_1t.execute("SELECT * FROM certskip_input WHERE " + q.sql()).fetch_arrow_table()
                                sk, rd_c, ord_s, cert_s, bytes_sk, ib = 0, 100, 0, 0, 0, 0
                            elapsed = perf_counter() - t0
                            assert _rows(tbl) == truth[q]
                            rows.append(dict(
                                rows=nrows, seed=seed, budget_bytes=budget, repetition=rep,
                                query_id=qi, policy=vname, wall_seconds=elapsed,
                                index_bytes=ib, row_groups_skipped=sk, row_groups_read=rd_c,
                                stats_skipped=ord_s, cert_skipped=cert_s,
                                estimated_bytes_skipped=bytes_sk, correct=True,
                            ))
                conn_sess.close()
                conn_1t.close()
                save_csv(root / "phase_a_lookup.csv", rows)
                save_csv(root / "phase_a_builds.csv", build_rows)
                print("phase_a_lookup", nrows, seed, budget, "complete", flush=True)


def make_adaptive_stream(regime, seed=71):
    rng = random.Random(seed + 3)
    base = templates("high_overlap")
    shift = templates("high_overlap", True)
    stream = []
    if regime == "stable":
        stream = [rng.choice(base) for _ in range(400)]
    elif regime == "abrupt_shift":
        stream = [rng.choice(base if i < 200 else shift) for i in range(400)]
    elif regime == "gradual_shift":
        for i in range(400):
            if i < 120:
                p_shift = 0.0
            elif i >= 280:
                p_shift = 1.0
            else:
                p_shift = (i - 120) / 160.0
            stream.append(rng.choice(shift if rng.random() < p_shift else base))
    elif regime == "recurring":
        for i in range(400):
            use_shift = (100 <= i < 200) or (300 <= i < 400)
            stream.append(rng.choice(shift if use_shift else base))
    elif regime == "noisy":
        for _ in range(400):
            if rng.random() < 0.20:
                x = rng.randrange(2, 96)
                y = rng.randrange(2, 96)
                stream.append(R.of(x=I(x, x + 2), y=I(y, y + 2)))
            else:
                stream.append(rng.choice(base))
    else:
        raise ValueError(regime)
    train_rng = random.Random(seed + 1)
    train = workload([train_rng.choice(base) for _ in range(240)])
    return train, stream


def phase_b_adaptive(args, root):
    """Evaluate all 5 workload regimes + Phase 3 adaptive ablations."""
    path = data_file(root, 1_000_000, 71, "correlated")
    budget = 98304
    regimes = ["stable", "abrupt_shift", "gradual_shift", "recurring", "noisy"]
    samples = []
    builds = []
    decisions = []

    for regime in regimes:
        train, stream = make_adaptive_stream(regime, 71)
        truth = duck_truth(path, stream)

        policy_list = [
            "native_duckdb_fresh",
            "native_duckdb_session",
            "ordinary_adapter",
            "original_periodic",
            "phase2_cache_lookup",
            "phase2_full",
            "phase3_adaptive",
        ]
        if regime == "abrupt_shift":
            policy_list += [
                "phase3_no_triggers",
                "phase3_no_incremental",
                "phase3_no_reader_reuse",
                "phase3_no_native_exec",
                "phase3_no_compiled_sel",
            ]

        for rep in range(1, args.repeats + 1):
            sessions = {}
            for name in policy_list:
                opts = dict(memory_budget=budget, epoch_size=20, window_size=40, candidate_strategy="queries")
                if name == "original_periodic":
                    sessions[name] = CertSkip([path], **opts)
                elif name == "phase2_cache_lookup":
                    sessions[name] = OptimizedCertSkip([path], reuse=True, lookup=True, triggers=False, **opts)
                elif name == "phase2_full":
                    sessions[name] = OptimizedCertSkip([path], reuse=True, lookup=True, triggers=True, **opts)
                elif name == "phase3_adaptive":
                    sessions[name] = Phase3CertSkip([path], **opts)
                elif name == "phase3_no_triggers":
                    sessions[name] = Phase3CertSkip([path], triggers=False, **opts)
                elif name == "phase3_no_incremental":
                    sessions[name] = Phase3CertSkip([path], incremental=False, **opts)
                elif name == "phase3_no_reader_reuse":
                    sessions[name] = Phase3CertSkip([path], reuse_readers=False, **opts)
                elif name == "phase3_no_native_exec":
                    sessions[name] = Phase3CertSkip([path], native_exec=False, **opts)
                elif name == "phase3_no_compiled_sel":
                    sessions[name] = Phase3CertSkip([path], compiled_selection=False, **opts)

            for name, s in sessions.items():
                rep_build = s.train(train)
                st = rep_build.stats
                res_b = s.resident_bytes if hasattr(s, "resident_bytes") else s.index.memory_bytes
                assert res_b <= budget
                builds.append(dict(
                    regime=regime, repetition=rep, policy=name, before_query=0,
                    resident_bytes=res_b, index_bytes=s.index.memory_bytes,
                    certificates_selected=len(s.index),
                    pairs_verified=getattr(st, "pairs_verified", st.candidates * st.row_groups_verified),
                    pairs_reused=getattr(st, "pairs_reused", 0),
                    total_seconds=st.total_seconds, verification_seconds=st.verification_seconds,
                    selection_seconds=st.selection_seconds,
                    incremental_kept=getattr(st, "incremental_kept", False),
                ))

            conn_sess = duckdb.connect()
            conn_sess.read_parquet([str(path)]).create_view("certskip_input")
            conn_sess.execute("SELECT * FROM certskip_input WHERE " + stream[0].sql()).fetch_arrow_table()
            execute_sql([path], "SELECT * FROM certskip_input WHERE " + stream[0].sql())
            execute([path], stream[0], None)

            for qi, q in enumerate(stream, 1):
                order = list(policy_list)
                random.Random(71 + rep + qi).shuffle(order)
                for name in order:
                    s = sessions.get(name)
                    ref_before = s.refresh_count if s else 0
                    is_boundary = s is not None and s._pending >= s.epoch_size
                    if s is not None:
                        assert s.workload.snapshot() == workload(stream[max(0, qi - 41):qi - 1]).snapshot()

                    t0 = perf_counter()
                    if name == "native_duckdb_fresh":
                        tbl = execute_sql([path], "SELECT * FROM certskip_input WHERE " + q.sql())
                        sk, rd_c, bytes_sk = 0, 100, 0
                    elif name == "native_duckdb_session":
                        tbl = conn_sess.execute("SELECT * FROM certskip_input WHERE " + q.sql()).fetch_arrow_table()
                        sk, rd_c, bytes_sk = 0, 100, 0
                    elif name == "ordinary_adapter":
                        res = execute([path], q, None)
                        tbl, sk, rd_c, bytes_sk = res.table, res.stats.row_groups_skipped, res.stats.row_groups_read, res.stats.estimated_bytes_skipped
                    else:
                        res = s.execute(q)
                        tbl, sk, rd_c, bytes_sk = res.table, res.stats.row_groups_skipped, res.stats.row_groups_read, res.stats.estimated_bytes_skipped
                    wall = perf_counter() - t0
                    assert _rows(tbl) == truth[q]

                    res_b = s.resident_bytes if (s and hasattr(s, "resident_bytes")) else (s.index.memory_bytes if s else 0)
                    assert res_b <= budget
                    ref_sec = 0.0
                    if s and s.refresh_count != ref_before:
                        st = s.last_build
                        ref_sec = st.total_seconds
                        builds.append(dict(
                            regime=regime, repetition=rep, policy=name, before_query=qi,
                            resident_bytes=res_b, index_bytes=s.index.memory_bytes,
                            certificates_selected=len(s.index),
                            pairs_verified=getattr(st, "pairs_verified", st.candidates * st.row_groups_verified),
                            pairs_reused=getattr(st, "pairs_reused", 0),
                            total_seconds=st.total_seconds, verification_seconds=st.verification_seconds,
                            selection_seconds=st.selection_seconds,
                            incremental_kept=getattr(st, "incremental_kept", False),
                        ))
                    if is_boundary:
                        decisions.append(dict(
                            regime=regime, repetition=rep, policy=name, before_query=qi,
                            refreshed=(s.refresh_count != ref_before),
                            reason=s.refresh_reason if hasattr(s, "refresh_reason") else "periodic",
                        ))
                    samples.append(dict(
                        regime=regime, repetition=rep, policy=name, query_id=qi,
                        block=(qi - 1) // 20 + 1, wall_seconds=wall, refresh_seconds=ref_sec,
                        resident_bytes=res_b, index_bytes=s.index.memory_bytes if s else 0,
                        row_groups_skipped=sk, row_groups_read=rd_c,
                        estimated_bytes_skipped=bytes_sk, correct=True,
                    ))
            conn_sess.close()
            save_csv(root / "phase_b_adaptive.csv", samples)
            save_csv(root / "phase_b_builds.csv", builds)
            save_csv(root / "phase_b_decisions.csv", decisions)
            print("phase_b", regime, "rep", rep, "complete", flush=True)


def make_correlation_workload(mode, seed=71):
    rng = random.Random(seed + 11)
    if mode == "sparse_random":
        # Genuine sparse queries over 5000x5000 domain where some 10k-row groups are empty
        qs = [R.of(x=I(x, x + 5), y=I(y, y + 5)) for x, y in
              [(rng.randrange(0, 4990), rng.randrange(0, 4990)) for _ in range(16)]]
        # Include narrower sub-queries inside those boxes for evaluation
        eval_pool = []
        for q in qs:
            d = dict(q.terms)
            eval_pool.append(R.of(x=I(d["x"].lower + 1, d["x"].lower + 3), y=I(d["y"].lower + 1, d["y"].lower + 3)))
    else:
        # Standard [0, 100)^2 box workload
        qs = [R.of(x=I(x, x + 4), y=I(y, y + 4)) for x, y in
              [(rng.randrange(2, 42), rng.randrange(52, 92)) for _ in range(16)]]
        eval_pool = []
        for q in qs:
            d = dict(q.terms)
            eval_pool.append(R.of(x=I(d["x"].lower + 1, d["x"].lower + 2), y=I(d["y"].lower + 1, d["y"].lower + 2)))
    assert not (set(qs) & set(eval_pool))
    train = workload([rng.choice(qs) for _ in range(160)])
    stream = [rng.choice(eval_pool) for _ in range(200)]
    return train, stream


def phase_c_correlations(args, root):
    """Evaluate dense_random, sparse_random, partially_correlated, strongly_correlated."""
    budget = 98304
    regimes = ["dense_random", "sparse_random", "partially_correlated", "strongly_correlated"]
    samples = []
    builds = []

    for mode in regimes:
        path = make_phase3_dataset(root, f"phase_c_{mode}", mode, 1_000_000, 100, 71, wide=False)
        train, stream = make_correlation_workload(mode, 71)
        truth = duck_truth(path, stream)

        variants = [
            "native_duckdb_session",
            "ordinary_adapter",
            "phase2_full",
            "phase3_no_bypass_no_screen",
            "phase3_screen_only",
            "phase3_full",
        ]

        for rep in range(1, args.repeats + 1):
            sessions = {}
            opts = dict(memory_budget=budget, epoch_size=20, window_size=40)
            sessions["phase2_full"] = OptimizedCertSkip([path], candidate_strategy="queries", **opts)
            sessions["phase3_no_bypass_no_screen"] = Phase3CertSkip(
                [path], candidate_strategy="queries", auto_bypass=False, screen_verify=False, **opts
            )
            sessions["phase3_screen_only"] = Phase3CertSkip(
                [path], candidate_strategy="refined", auto_bypass=False, screen_verify=True, **opts
            )
            sessions["phase3_full"] = Phase3CertSkip(
                [path], candidate_strategy="refined", auto_bypass=True, screen_verify=True, **opts
            )

            for name, s in sessions.items():
                res_b = s.train(train)
                st = res_b.stats
                rb = s.resident_bytes
                assert rb <= budget
                builds.append(dict(
                    mode=mode, repetition=rep, policy=name, before_query=0,
                    resident_bytes=rb, certificates_selected=len(s.index),
                    pairs_verified=st.pairs_verified, pairs_reused=st.pairs_reused,
                    total_seconds=st.total_seconds,
                    bypassed=getattr(s, "is_bypassed", False),
                ))

            conn_sess = duckdb.connect()
            conn_sess.read_parquet([str(path)]).create_view("certskip_input")
            conn_sess.execute("SELECT * FROM certskip_input WHERE " + stream[0].sql()).fetch_arrow_table()
            execute([path], stream[0], None)

            for qi, q in enumerate(stream, 1):
                order = list(variants)
                random.Random(71 + rep + qi).shuffle(order)
                for name in order:
                    s = sessions.get(name)
                    ref_before = s.refresh_count if s else 0
                    t0 = perf_counter()
                    if name == "native_duckdb_session":
                        tbl = conn_sess.execute("SELECT * FROM certskip_input WHERE " + q.sql()).fetch_arrow_table()
                        sk, rd_c, bytes_sk = 0, 100, 0
                    elif name == "ordinary_adapter":
                        res = execute([path], q, None)
                        tbl, sk, rd_c, bytes_sk = res.table, res.stats.row_groups_skipped, res.stats.row_groups_read, res.stats.estimated_bytes_skipped
                    else:
                        res = s.execute(q)
                        tbl, sk, rd_c, bytes_sk = res.table, res.stats.row_groups_skipped, res.stats.row_groups_read, res.stats.estimated_bytes_skipped
                    wall = perf_counter() - t0
                    assert _rows(tbl) == truth[q]
                    rb = s.resident_bytes if s else 0
                    assert rb <= budget
                    ref_sec = 0.0
                    if s and s.refresh_count != ref_before:
                        st = s.last_build
                        ref_sec = st.total_seconds
                        builds.append(dict(
                            mode=mode, repetition=rep, policy=name, before_query=qi,
                            resident_bytes=rb, certificates_selected=len(s.index),
                            pairs_verified=st.pairs_verified, pairs_reused=st.pairs_reused,
                            total_seconds=st.total_seconds,
                            bypassed=getattr(s, "is_bypassed", False),
                        ))
                    samples.append(dict(
                        mode=mode, repetition=rep, policy=name, query_id=qi,
                        wall_seconds=wall, refresh_seconds=ref_sec,
                        resident_bytes=rb, row_groups_skipped=sk, row_groups_read=rd_c,
                        estimated_bytes_skipped=bytes_sk,
                        bypassed=getattr(s, "is_bypassed", False) if s else False,
                        correct=True,
                    ))
            conn_sess.close()
            save_csv(root / "phase_c_correlations.csv", samples)
            save_csv(root / "phase_c_builds.csv", builds)
            print("phase_c", mode, "rep", rep, "complete", flush=True)


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--phase", choices=["all", "profile", "lookup", "adaptive", "correlations"], default="all")
    p.add_argument("--output", default="results/phase3-study")
    p.add_argument("--repeats", type=int, default=5)
    p.add_argument("--sizes", type=int, nargs="+", default=[100_000, 1_000_000])
    p.add_argument("--seeds", type=int, nargs="+", default=[71, 103, 211])
    p.add_argument("--budgets", type=int, nargs="+", default=[32768, 98304])
    args = p.parse_args()
    if args.repeats < 5:
        raise ValueError("Phase 3 requires at least 5 repetitions")
    root = Path(args.output).resolve()
    root.mkdir(parents=True, exist_ok=True)
    started = perf_counter()

    for name, fn in [
        ("profile", phase_a_profile),
        ("lookup", phase_a_lookup),
        ("adaptive", phase_b_adaptive),
        ("correlations", phase_c_correlations),
    ]:
        if args.phase in ("all", name):
            fn(args, root)

    (root / f"manifest-{args.phase}.json").write_text(json.dumps({
        "arguments": vars(args),
        "seconds": perf_counter() - started,
        "python": sys.version,
        "pyarrow": pa.__version__,
        "duckdb": duckdb.__version__,
        "platform": platform_capabilities(),
        "source_sha256": {
            str(p): hashlib.sha256(p.read_bytes()).hexdigest()
            for p in [Path("certskip/phase3.py"), Path("cpp/fast_engine.cpp"), Path("examples/phase3_study.py")]
        },
    }, indent=2))
    print("DONE phase3_study", args.phase, round(perf_counter() - started, 2), "s", flush=True)


if __name__ == "__main__":
    main()
