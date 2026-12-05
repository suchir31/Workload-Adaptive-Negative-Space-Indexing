"""Regression tests for late materialization, sparse decoding, batched reads and bypass."""
import itertools
import os

import duckdb
import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from certskip import Interval as I, Region as R, Workload, execute_sql
from certskip.engine import FileChangedError
from certskip.experiments import _rows
from certskip import phase3
from certskip.phase3 import (BypassPolicy, Phase3CertSkip, ReaderPool, execute_fast,
                             pack_phase3, prepare_phase3)


@pytest.fixture
def mixed(tmp_path):
    """Correlated x/y plus every column kind: sparse-eligible numerics (with nulls) and
    dense-path types (bool, string, timestamp, int16, uint32)."""
    rng = np.random.default_rng(7)
    n = 4000
    x = rng.integers(0, 100, n)
    y = np.where((np.arange(n) // 500) % 4 == 0, rng.integers(0, 100, n), x)
    nulls = rng.random(n) < 0.1
    table = pa.table({
        'x': pa.array(x, pa.int64()),
        'y': pa.array(y, pa.int64()),
        'i32': pa.array(rng.integers(-5, 5, n), pa.int32(), mask=nulls),
        'f64': pa.array(rng.random(n), pa.float64()),
        'f32': pa.array(rng.random(n).astype('float32'), pa.float32(), mask=~nulls & (rng.random(n) < .05)),
        'i64n': pa.array(rng.integers(0, 10**9, n), pa.int64(), mask=nulls),
        'flag': pa.array(rng.random(n) < .5),
        's': pa.array([f'r{i % 37}' for i in range(n)]),
        'ts': pa.array(rng.integers(0, 10**12, n), pa.timestamp('us')),
        'i16': pa.array(rng.integers(-100, 100, n), pa.int16()),
        'u32': pa.array(rng.integers(0, 1000, n), pa.uint32()),
    })
    path = tmp_path / 'mixed.parquet'
    pq.write_table(table, path, row_group_size=500)
    return path


QUERIES = [
    R.of(x=I(10, 14), y=I(60, 70)),       # off-diagonal: few rows, certificate target
    R.of(x=I(0, 99)),                     # everything matches
    R.of(x=I(200, 300)),                  # nothing matches (statistics prune)
    R.of(x=I.eq(5), y=I.eq(5)),           # diagonal equality
    R(),                                  # no predicate
]


def truth(path, q):
    sql = 'SELECT * FROM certskip_input' + (' WHERE ' + q.sql() if q.terms else '')
    return _rows(execute_sql([path], sql))


def built_index(path, queries):
    w = Workload()
    for q in queries:
        w.observe(q, 5)
    grouped, gb, *_ = prepare_phase3([str(path)], w, candidate_limit=48, candidate_strategy='queries')
    index, _ = pack_phase3(grouped, gb, 1 << 20, native_lookup=True, compiled_selection=True)
    return index


@pytest.mark.parametrize('late,sparse,batched', list(itertools.product([True, False], repeat=3)))
def test_all_switch_combinations_match_baseline_and_duckdb(mixed, late, sparse, batched):
    index = built_index(mixed, [R.of(x=I(10, 14), y=I(60, 70))])
    pool = ReaderPool(max_bytes=1 << 20)
    schema = pq.read_schema(mixed)
    for q in QUERIES:
        base = execute_fast([mixed], q, index, reader_pool=pool, late_materialize=False)
        res = execute_fast([mixed], q, index, reader_pool=pool, late_materialize=late,
                           sparse_decode=sparse, batched=batched)
        assert _rows(res.table) == _rows(base.table) == truth(mixed, q)
        assert res.table.schema.equals(schema)
        assert res.table.column_names == base.table.column_names
        for f in ('row_groups_read', 'row_groups_skipped', 'estimated_bytes_skipped',
                  'row_groups_skipped_by_certificates', 'row_groups_skipped_by_statistics'):
            assert getattr(res.stats, f) == getattr(base.stats, f), f
        assert res.stats.execution_path == 'certskip_native'


def test_certificates_skip_groups_and_sparse_rows_keep_order(mixed):
    q = R.of(x=I(10, 14), y=I(60, 70))
    index = built_index(mixed, [q])
    res = execute_fast([mixed], q, index)
    assert res.stats.row_groups_skipped_by_certificates > 0
    # Row order is file order, identical to a full read filtered in order.
    import pyarrow.compute as pc
    full = pq.read_table(mixed)
    mask = pc.and_(pc.and_(pc.greater_equal(full['x'], 10), pc.less_equal(full['x'], 14)),
                   pc.and_(pc.greater_equal(full['y'], 60), pc.less_equal(full['y'], 70)))
    assert res.table.equals(full.filter(mask))


def test_native_selected_handles_empty_and_predicate_only(tmp_path):
    path = tmp_path / 'xy.parquet'
    pq.write_table(pa.table({'x': list(range(100)), 'y': list(range(100))}), path, row_group_size=10)
    with open(path, 'rb') as f:
        reader = phase3._native.Reader(f.fileno())
    q = R.of(x=I(15, 25), y=I(15, 25)).to_dict()
    empty, _ = reader.execute_selected([], q)
    assert empty.num_rows == 0 and empty.schema.names == ['x', 'y']
    tbl, _ = reader.execute_selected([1, 2], q)  # every column is a predicate column
    assert tbl.column('x').to_pylist() == list(range(15, 26))
    with pytest.raises(Exception):
        reader.execute_selected([99], q)


def test_bypass_policy_decisions():
    p = BypassPolicy()
    big = 2 * p.min_bypass_bytes
    assert p.choose(big, 0, big // 10, big - big // 10, True) == ('certskip_native', 'pruning_pays')
    assert p.choose(big, 0, big, 0, True) == ('duckdb', 'no_certificate_coverage')
    assert p.choose(big, 0, int(big * .95), int(big * .05), True) == ('duckdb', 'insufficient_pruning')
    assert p.choose(1000, 0, 1000, 0, True) == ('certskip_native', 'below_bypass_size')
    assert p.choose(big, big, 0, 0, True) == ('certskip_native', 'below_bypass_size')
    assert BypassPolicy(enabled=False).choose(big, 0, big, 0, True)[0] == 'certskip_native'
    # Without a reusable connection the fresh-connection cost is charged to DuckDB.
    slow_conn = BypassPolicy(fresh_connection_seconds=10.0)
    assert slow_conn.choose(big, 0, big, 0, False)[0] == 'certskip_native'


FORCE = BypassPolicy(min_bypass_bytes=0, native_bytes_per_second=1.0)


def test_forced_bypass_matches_and_preserves_borrowed_connection(mixed):
    schema = pq.read_schema(mixed)
    with duckdb.connect() as conn:
        conn.execute('CREATE TABLE certskip_input AS SELECT 42 AS sentinel')
        before = conn.execute('SHOW TABLES').fetchall()
        for q in QUERIES:
            res = execute_fast([mixed], q, None, bypass=FORCE, connection=conn)
            if res.stats.row_groups_skipped_by_statistics == res.stats.row_groups_skipped + res.stats.row_groups_read:
                # Statistics removed every group: nothing to scan, native is free.
                assert res.stats.path_reason == 'native_scan_cheaper'
            else:
                assert res.stats.execution_path == 'duckdb'
                assert res.stats.path_reason == 'no_certificate_coverage'
            assert _rows(res.table) == truth(mixed, q)
            assert res.table.schema.equals(schema)
            assert conn.execute('SHOW TABLES').fetchall() == before
        assert conn.execute('SELECT * FROM certskip_input').fetchall() == [(42,)]


def test_bypass_without_connection_and_disabled(mixed):
    q = QUERIES[0]
    res = execute_fast([mixed], q, None, bypass=FORCE)  # fresh connection, owned and closed
    assert res.stats.execution_path == 'duckdb' and _rows(res.table) == truth(mixed, q)
    res = execute_fast([mixed], q, None, bypass=False)
    assert res.stats.execution_path == 'certskip_native'


def test_bypass_reports_planned_certificate_skips(mixed):
    q = R.of(x=I(10, 14), y=I(60, 70))
    index = built_index(mixed, [q])
    native = execute_fast([mixed], q, index)
    ducked = execute_fast([mixed], q, index, bypass=FORCE)
    assert ducked.stats.execution_path == 'duckdb' and ducked.stats.path_reason == 'insufficient_pruning'
    assert ducked.stats.row_groups_skipped_by_certificates == 0
    assert ducked.stats.planned_certificate_skips == native.stats.row_groups_skipped_by_certificates > 0


def test_file_change_during_bypass_is_detected(mixed, monkeypatch):
    original = phase3._duckdb_execute

    def mutate(files, *args):
        out = original(files, *args)
        os.utime(files[0], ns=(1, 1))
        return out
    monkeypatch.setattr(phase3, '_duckdb_execute', mutate)
    with pytest.raises(FileChangedError):
        execute_fast([mixed], QUERIES[0], None, reader_pool=ReaderPool(max_bytes=1 << 20), bypass=FORCE)


def test_session_bypass_connection_lifecycle_and_causal_window(mixed):
    q = R.of(x=I(10, 14), y=I(60, 70))
    w = Workload()
    w.observe(q, 10)
    with Phase3CertSkip([mixed], memory_budget=1 << 20, epoch_size=5, window_size=10,
                        candidate_strategy='queries', bypass=FORCE) as s:
        s.train(w)
        for qq in QUERIES * 3:
            res = s.execute(qq)
            assert _rows(res.table) == truth(mixed, qq)
            if qq != QUERIES[2]:  # QUERIES[2] is fully removed by statistics
                assert res.stats.execution_path == 'duckdb', res.stats.path_reason
        assert s._connection is not None
        assert [x for x, _ in s.workload.snapshot()]  # history recorded on the bypass path
        # Planned certificate skips keep the session's pruning signal alive.
        assert s._state.epoch_cert_skipped > 0 or s.refresh_count > 1
    assert s._connection is None
    with pytest.raises(RuntimeError, match='closed'):
        s.execute(q)
    s.close()  # idempotent


def test_session_default_keeps_native_on_small_files(mixed):
    q = R.of(x=I(10, 14), y=I(60, 70))
    w = Workload()
    w.observe(q, 10)
    with Phase3CertSkip([mixed], memory_budget=1 << 20, candidate_strategy='queries') as s:
        s.train(w)
        res = s.execute(q)
        assert res.stats.execution_path == 'certskip_native'
        assert res.stats.path_reason == 'below_bypass_size'
        assert _rows(res.table) == truth(mixed, q)
