import os
import random

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from certskip import Interval as I, Region as R, Workload, execute, execute_sql, _native
from certskip.engine import FileChangedError, _stats_exclude
from certskip.experiments import _rows, generate_dataset
from certskip.phase3 import (
    NativeIndexWrapper,
    Phase3CertSkip,
    ReaderPool,
    execute_fast,
    generate_phase3_candidates,
    pack_phase3,
    prepare_phase3,
)
from certskip.sysmetrics import (
    apply_fd_cache_hint,
    capture_io,
    delta_io,
    platform_capabilities,
    try_drop_linux_page_cache,
)


def work(*qs):
    w = Workload()
    for q in qs:
        w.observe(q)
    return w


def test_native_execute_matches_duckdb_all_types_and_extremes(tmp_path):
    path = tmp_path / "all_types.parquet"
    table = pa.table({
        "i8": pa.array([-128, 0, 127, None, -1, 5], type=pa.int8()),
        "i64": pa.array([-(2**63), 0, 2**63 - 1, None, 10, 10], type=pa.int64()),
        "u64": pa.array([0, 42, 2**64 - 1, None, 100, 100], type=pa.uint64()),
        "flag": pa.array([True, False, True, None, False, False], type=pa.bool_()),
        'odd"s': pa.array(["a'b", "c", "a'b", None, "z", "z"], type=pa.string()),
    })
    pq.write_table(table, path, row_group_size=2)

    queries = [
        R(),
        R.of(i8=I(-128, 0, True, False)),
        R.of(i64=I.eq(-(2**63))),
        R.of(i64=I(0, None, False, True)),
        R.of(u64=I.eq(2**64 - 1)),
        R.of(u64=I(0, 50)),
        R.of(flag=I.eq(False)),
        R((('odd"s', I.eq("a'b")),)),
        R.of(i64=I.eq(10), flag=I.eq(False)),
        R.of(i8=I.eq(99)),  # all skipped by stats
    ]

    w = work(*queries)
    grouped, gbytes, _, _, _ = prepare_phase3([str(path)], w, candidate_strategy="queries")
    ix, _ = pack_phase3(grouped, gbytes, 32768, compiled_selection=True)
    pool = ReaderPool(max_bytes=65536)

    for q in queries:
        res_fast = execute_fast([path], q, ix, reader_pool=pool)
        res_duck = execute_sql([path], "SELECT * FROM certskip_input WHERE " + q.sql())
        assert _rows(res_fast.table) == _rows(res_duck)
        assert res_fast.table.schema.equals(table.schema)


def test_stats_exclude_mask_matches_python_and_nested_collision(tmp_path):
    path = tmp_path / "nested.parquet"
    table = pa.table({
        "nested": [{"a": 100, "b": 200}, {"a": 100, "b": 200}, {"a": 100, "b": 200}],
        "nested.a": [1, 2, 3],
        "allnull": pa.array([None, None, None], type=pa.int64()),
        "u": pa.array([0, 10, 2**64 - 1], type=pa.uint64()),
    })
    pq.write_table(table, path, row_group_size=1)
    pf = pq.ParquetFile(path)
    with open(path, "rb") as h:
        rd = _native.Reader(h.fileno())
        for q in [
            R.of(**{"nested.a": I.eq(1)}),
            R.of(**{"nested.a": I.eq(100)}),
            R.of(allnull=I.eq(5)),
            R.of(u=I.eq(2**64 - 1)),
            R.of(u=I(-10, -1)),
        ]:
            expected = [_stats_exclude(pf.metadata.row_group(g), q) for g in range(3)]
            assert list(rd.stats_exclude_mask(q.to_dict())) == expected


def test_verify_screened_matches_exact_verify_across_batch_sizes(tmp_path):
    rng = random.Random(99)
    path = tmp_path / "screen.parquet"
    rows = [
        {"x": rng.choice([None, 0, 1, 2, 3, 4, 5, 6, 7]), "y": rng.choice([None, "a", "b", "c"])}
        for _ in range(150)
    ]
    pq.write_table(pa.Table.from_pylist(rows), path, row_group_size=30)
    cands = [
        R.of(x=I(0, 2), y=I.eq("a")),
        R.of(x=I.eq(7), y=I.eq("c")),
        R.of(x=I(4, 6, False, True)),
        R.of(y=I.eq("missing")),
    ]
    native_cands = [c.to_dict() for c in cands]
    with open(path, "rb") as h:
        rd = _native.Reader(h.fileno())
        for g in range(5):
            exact = list(rd.verify(g, native_cands, 65536))
            for sr, bs in [(1, 2), (3, 7), (16, 16), (256, 2048)]:
                assert list(rd.verify_screened(g, native_cands, sr, bs)) == exact


def test_reader_pool_invalidation_and_mutation_detection(tmp_path):
    path = tmp_path / "data.parquet"
    replacement = tmp_path / "rep.parquet"
    pq.write_table(pa.table({"x": [1, 2], "y": [10, 20]}), path)
    pq.write_table(pa.table({"x": [9], "y": [9]}), replacement)

    s = Phase3CertSkip([path], memory_budget=65536, epoch_size=10, window_size=20)
    q = R.of(x=I.eq(9), y=I.eq(9))
    s.train(work(q))
    assert s.execute(q).table.num_rows == 0

    # Replace file externally: ReaderPool + index must both invalidate immediately.
    os.replace(replacement, path)
    res = s.execute(q)
    assert res.table.to_pylist() == [{"x": 9, "y": 9}]

    # In-place rewrite: must also invalidate immediately.
    pq.write_table(pa.table({"x": [9, 9], "y": [9, 9]}), path)
    assert s.execute(q).table.num_rows == 2

    # Concurrent mid-operation mutation must raise FileChangedError.
    pool = ReaderPool(max_bytes=65536)
    with pytest.raises(FileChangedError):
        with pool.acquire([str(path.resolve())]):
            with open(path, "ab") as h:
                h.write(b"mutated")


def test_compiled_selection_fits_more_proofs_within_budget(tmp_path):
    path = tmp_path / "corr.parquet"
    generate_dataset(path, mode="correlated", groups=20, group_size=200, seed=71)
    qs = [R.of(x=I(i, i + 1), y=I(i + 50, i + 51)) for i in range(15)]
    w = work(*qs)
    grouped, gb, _, _, _ = prepare_phase3([str(path.resolve())], w, candidate_strategy="queries")
    ix_json, _ = pack_phase3(grouped, gb, 8192, compiled_selection=False)
    ix_comp, _ = pack_phase3(grouped, gb, 8192, compiled_selection=True)
    assert ix_json.memory_bytes <= 8192
    assert ix_comp.memory_bytes <= 8192
    assert len(ix_comp) > len(ix_json)


def test_phase3_adaptive_abrupt_shift_recurring_and_incremental(tmp_path):
    path = tmp_path / "adapt.parquet"
    generate_dataset(path, mode="correlated", groups=20, group_size=200, seed=71)
    regime_a = [R.of(x=I(10, 14), y=I(60, 64)), R.of(x=I(20, 24), y=I(70, 74))]
    regime_b = [R.of(x=I(60, 64), y=I(10, 14)), R.of(x=I(70, 74), y=I(20, 24))]

    s = Phase3CertSkip(
        [path],
        memory_budget=65536,
        epoch_size=4,
        window_size=8,
        candidate_strategy="queries",
    )
    s.train(work(*regime_a))
    # Stable workload skips refresh
    for i in range(8):
        s.execute(regime_a[i % 2])
    assert s.skipped_refreshes >= 1
    assert s.refresh_reason == "stable_workload"
    assert s.resident_bytes <= 65536

    # Abrupt shift overrides payback deferral and recovers immediately
    for i in range(8):
        s.execute(regime_b[i % 2])
    assert s.refresh_reason in ("drift_override", "pruning_collapse", "workload_change", "built")
    res_b = s.execute(regime_b[0])
    assert res_b.stats.row_groups_skipped_by_certificates > 0

    # Recurring return to regime A reuses cached proofs with 0 verification scans
    for i in range(8):
        s.execute(regime_a[i % 2])
    assert s.last_build.pairs_verified == 0
    assert s.execute(regime_a[0]).stats.row_groups_skipped_by_certificates > 0


def test_phase3_auto_bypass_on_dense_random_and_refined_candidates(tmp_path):
    path = tmp_path / "dense_random.parquet"
    generate_dataset(path, mode="independent", groups=10, group_size=500, seed=71)
    broad = [R.of(x=I(0, 49), y=I(0, 49)), R.of(x=I(50, 99), y=I(50, 99))]

    s = Phase3CertSkip(
        [path],
        memory_budget=32768,
        epoch_size=4,
        window_size=8,
        candidate_strategy="refined",
        auto_bypass=True,
    )
    s.train(work(*broad))
    assert s.is_bypassed
    assert s.refresh_reason == "auto_bypass_empty"
    for i in range(8):
        res = s.execute(broad[i % 2])
        assert res.stats.row_groups_skipped_by_certificates == 0
    assert s.skipped_refreshes >= 1

    # Refined candidate generator creates subdivisions of broad intervals
    cands = generate_phase3_candidates(work(R.of(x=I(0, 20), y=I(50, 70))), limit=10, strategy="refined")
    assert len(cands) > 1
    assert any(c != R.of(x=I(0, 20), y=I(50, 70)) for c in cands)


def test_sysmetrics_portable_apis(tmp_path):
    b = capture_io()
    a = capture_io()
    d = delta_io(b, a)
    assert d["physical_read_bytes"] >= 0
    caps = platform_capabilities()
    assert "platform" in caps
    drop = try_drop_linux_page_cache()
    assert "dropped" in drop
    p = tmp_path / "f.bin"
    p.write_bytes(b"1234")
    with open(p, "rb") as h:
        hint = apply_fd_cache_hint(h.fileno())
        assert hint["is_verified_cold_storage"] is False
