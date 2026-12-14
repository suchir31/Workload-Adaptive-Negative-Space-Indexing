"""Correctness of the comparative baselines (comparative/): grid occupancy, composite
Bloom filters and workload-independent certificates. The only acceptable pruning error
is zero: every skipped row group must truly contain no matching row."""
import os

import duckdb
import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from certskip import Interval as I, Region as R, Workload
from certskip.experiments import _rows
from certskip.phase3 import ReaderPool, execute_fast, pack_phase3, prepare_phase3
from comparative.baselines import (BloomIndex, GridIndex, composite_hash, file_version,
                                   independent_certificate_workload, load_columns,
                                   matching_groups, tune_grid)


@pytest.fixture
def data(tmp_path):
    """Correlated x/y (with an independent band), a third column and nulls."""
    rng = np.random.default_rng(3)
    n, gs = 6000, 300
    x = rng.integers(0, 60, n)
    y = np.where((np.arange(n) // gs) % 4 == 0, rng.integers(0, 60, n), x + rng.integers(-2, 3, n))
    z = rng.integers(-5, 6, n)
    nulls = rng.random(n) < 0.05
    t = pa.table({'x': pa.array(x, pa.int64()), 'y': pa.array(y, pa.int64(), mask=nulls),
                  'z': pa.array(z, pa.int32(), mask=rng.random(n) < 0.05)})
    p = tmp_path / 'd.parquet'
    pq.write_table(t, p, row_group_size=gs)
    return p


def random_queries(rng, count, dims=('x', 'y')):
    out = []
    for _ in range(count):
        terms = {}
        for d in dims:
            r = rng.random()
            a = int(rng.integers(-10, 75))
            if r < 0.25:
                terms[d] = I.eq(a)
            elif r < 0.55:
                terms[d] = I(a, a + int(rng.integers(0, 15)))
            elif r < 0.65:
                terms[d] = I(lower=a, lower_closed=bool(rng.random() < .5))
            elif r < 0.75:
                terms[d] = I(upper=a, upper_closed=bool(rng.random() < .5))
            elif r < 0.85:
                terms[d] = I(a, a + 3, lower_closed=False, upper_closed=False)
            # else: unconstrained dimension
        if terms:
            out.append(R.of(**terms))
    return out


def no_wrong_skips(mask, cols, offsets, q):
    truth = matching_groups(cols, offsets, q)
    return not any(not mask[g] for g in truth)


@pytest.mark.parametrize('kind', ['equiwidth', 'quantile'])
@pytest.mark.parametrize('cells', [1, 3, 8, 64])
def test_grid_never_skips_matching_groups(data, kind, cells):
    cols, offsets = load_columns(data, ['x', 'y', 'z'])
    g = GridIndex.build(cols, offsets, ('x', 'y'), cells, kind)
    rng = np.random.default_rng(cells)
    for q in random_queries(rng, 300) + random_queries(rng, 100, ('x', 'y', 'z')):
        assert no_wrong_skips(g.may_contain(q), cols, offsets, q), q


def test_grid_three_dimensions_and_boundaries(data):
    cols, offsets = load_columns(data, ['x', 'y', 'z'])
    g = GridIndex.build(cols, offsets, ('x', 'y', 'z'), 6, 'equiwidth')
    rng = np.random.default_rng(9)
    for q in random_queries(rng, 300, ('x', 'y', 'z')):
        assert no_wrong_skips(g.may_contain(q), cols, offsets, q), q
    # Every cell boundary value as an equality and as the edge of a range.
    for e in g.inner_edges[0]:
        e = int(e)
        for q in (R.of(x=I.eq(e)), R.of(x=I.eq(e - 1)), R.of(x=I(e - 1, e), y=I.eq(e)),
                  R.of(x=I(upper=e, upper_closed=False)), R.of(x=I(lower=e - 1, lower_closed=False))):
            assert no_wrong_skips(g.may_contain(q), cols, offsets, q), q


def test_grid_prunes_empty_and_keeps_nonempty_regions(data):
    cols, offsets = load_columns(data, ['x', 'y'])
    g = GridIndex.build(cols, offsets, ('x', 'y'), 30, 'equiwidth')
    empty = R.of(x=I(0, 5), y=I(50, 59))           # far off the diagonal
    m = g.may_contain(empty)
    correlated = [k for k in range(len(offsets) - 1) if k % 4 != 0]
    assert not m[correlated].any() and m[0]          # independent band may hold such rows
    diagonal = R.of(x=I(20, 22), y=I(20, 22))
    assert m.sum() < g.may_contain(diagonal).sum()
    assert no_wrong_skips(g.may_contain(diagonal), cols, offsets, diagonal)


def test_grid_null_cell_and_unsupported_predicates(data):
    cols, offsets = load_columns(data, ['x', 'y'])
    g = GridIndex.build(cols, offsets, ('x', 'y'), 8, 'quantile')
    # A row with NULL y still matches a query that constrains only x.
    assert no_wrong_skips(g.may_contain(R.of(x=I(3, 4))), cols, offsets, R.of(x=I(3, 4)))
    assert not g.supports(R.of(z=I.eq(1)))
    assert g.may_contain(R.of(z=I.eq(1))).all()       # conservative: reads everything


def test_grid_tuning_respects_budget_and_ignores_evaluation(data):
    cols, offsets = load_columns(data, ['x', 'y'])
    train = Workload()
    train.observe(R.of(x=I(0, 5), y=I(50, 59)), 3)
    for budget in (200, 600, 2000, 20000):
        g, _, trials = tune_grid(cols, offsets, ('x', 'y'), budget, train)
        assert all(t['bytes'] <= budget for t in trials)
        if g is not None:
            assert g.memory_bytes <= budget
    assert tune_grid(cols, offsets, ('x', 'y'), 10, train)[0] is None   # infeasible is explicit


def test_bloom_membership_false_positives_and_support(data):
    cols, offsets = load_columns(data, ['x', 'y'])
    b = BloomIndex.build(cols, offsets, ('x', 'y'), 8000)
    assert b.memory_bytes <= 8000
    x, xv, _ = cols['x']
    y, yv, _ = cols['y']
    for gidx in range(len(offsets) - 1):
        s = slice(offsets[gidx], offsets[gidx + 1])
        keep = xv[s] & yv[s]
        keys = composite_hash([x[s][keep], y[s][keep]], b.seed)
        assert b._test(gidx, keys).all()               # no false negatives, ever
    assert 0 <= b.measured_fpr < 0.5
    rng = np.random.default_rng(5)
    for q in random_queries(rng, 400):
        m, kind = b.may_contain(q)
        assert no_wrong_skips(m, cols, offsets, q), (q, kind)
        if kind not in ('equality', 'enumerated'):
            assert m.all()                             # unsupported: conservative fallback
    assert b.support(R.of(x=I.eq(1)))[0] == 'unconstrained_dimension'
    assert b.support(R.of(x=I(1, 100), y=I(1, 100)))[0] == 'range_too_large'
    assert b.support(R.of(x=I(lower=1), y=I.eq(2)))[0] == 'open_range'
    assert b.support(R.of(x=I(1, 3, lower_closed=False), y=I.eq(2)))[0] == 'enumerated'
    assert BloomIndex.build(cols, offsets, ('x', 'y'), 100) is None   # budget too small


def test_bloom_false_positive_rate_falls_with_memory(data):
    cols, offsets = load_columns(data, ['x', 'y'])
    small = BloomIndex.build(cols, offsets, ('x', 'y'), 3000).measured_fpr
    large = BloomIndex.build(cols, offsets, ('x', 'y'), 40000).measured_fpr
    assert large < small


def test_stale_index_never_prunes(data):
    cols, offsets = load_columns(data, ['x', 'y'])
    g = GridIndex.build(cols, offsets, ('x', 'y'), 30, 'equiwidth')
    b = BloomIndex.build(cols, offsets, ('x', 'y'), 8000)
    g.version = b.version = file_version(data)
    q = R.of(x=I.eq(1), y=I.eq(55))
    assert not g.may_contain(q, file_version(data)).all()
    os.utime(data, ns=(1, 1))                           # the file token changes
    assert g.may_contain(q, file_version(data)).all()
    assert b.may_contain(q, file_version(data)) [1] == 'stale_index'


def test_independent_certificates_use_no_queries_and_are_exact(data):
    cols, offsets = load_columns(data, ['x', 'y'])
    w = independent_certificate_workload(cols, ('x', 'y'), scales=(2, 4, 8))
    assert len(w.snapshot()) == 4 + 16 + 64
    grouped, gb, *_ = prepare_phase3([str(data)], w, 10**6, 'queries')
    ix, _ = pack_phase3(grouped, gb, 4096)
    assert ix.memory_bytes <= 4096
    con = duckdb.connect()
    con.read_parquet(str(data)).create_view('certskip_input')
    rng = np.random.default_rng(11)
    pool = ReaderPool(max_bytes=1 << 20)
    skipped = 0
    for q in random_queries(rng, 120):
        res = execute_fast([data], q, ix, reader_pool=pool)
        truth = _rows(con.execute('SELECT * FROM certskip_input WHERE ' + q.sql()).fetch_arrow_table())
        assert _rows(res.table) == truth
        skipped += res.stats.row_groups_skipped_by_certificates
    assert skipped > 0


def test_randomized_end_to_end_against_duckdb(data):
    """Grid and Bloom survivors executed by the shared native path equal DuckDB."""
    cols, offsets = load_columns(data, ['x', 'y', 'z'])
    g = GridIndex.build(cols, offsets, ('x', 'y'), 16, 'quantile')
    b = BloomIndex.build(cols, offsets, ('x', 'y'), 8000)
    con = duckdb.connect()
    con.read_parquet(str(data)).create_view('certskip_input')
    pool = ReaderPool(max_bytes=1 << 20)
    rng = np.random.default_rng(13)
    for q in random_queries(rng, 150, ('x', 'y', 'z')):
        truth = _rows(con.execute('SELECT * FROM certskip_input WHERE ' + q.sql()).fetch_arrow_table())
        with pool.acquire([str(data)]) as snaps:
            p, v, r = snaps[0]
            surv, _ = r.plan_indexed(p, v, q.to_dict(), None)
            for mask in (g.may_contain(q), b.may_contain(q)[0]):
                keep = [k for k in surv if mask[k]]
                table, _ = r.execute_selected(keep, q.to_dict(), True, True, True, True)
                assert _rows(table) == truth, q
