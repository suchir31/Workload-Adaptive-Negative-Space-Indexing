"""Connection ownership, stream lifetime, snapshot safety, and module CLI regression tests."""
from concurrent.futures import ThreadPoolExecutor
import json
import subprocess
import sys

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from certskip import CertSkip, OptimizedCertSkip, Interval as I, Region as R, Workload, execute, execute_sql
from certskip import engine
from certskip.experiments import _rows


@pytest.fixture
def data(tmp_path):
    path = tmp_path / 'data.parquet'
    pq.write_table(pa.table({'x': [1, 1, 2, None, 5], 'y': [8, 8, 7, 3, 5]}),
                   path, row_group_size=2)
    return path


def test_borrowed_connection_preserves_relations_and_results(data):
    with duckdb.connect() as conn:
        conn.execute('CREATE TABLE certskip_input AS SELECT 42 AS sentinel')
        before = conn.execute('SHOW TABLES').fetchall()
        for q in (R(), R.of(x=I.eq(1)), R.of(x=I.eq(99)), R.of(x=I(1, 5))):
            result = execute([data], q, connection=conn)
            reference = execute_sql([data], 'SELECT * FROM certskip_input WHERE ' + q.sql())
            assert _rows(result.table) == _rows(reference)
            assert conn.execute('SHOW TABLES').fetchall() == before
            assert conn.execute('SELECT * FROM certskip_input').fetchall() == [(42,)]
        assert conn.execute('SELECT 1').fetchone() == (1,)


@pytest.mark.parametrize('session_cls', [CertSkip, OptimizedCertSkip])
@pytest.mark.parametrize('reuse', [False, True])
def test_session_connection_ownership_and_close(data, monkeypatch, reuse, session_cls):
    original = duckdb.connect
    connections = []
    def connect(*args, **kwargs):
        conn = original(*args, **kwargs)
        connections.append(conn)
        return conn
    monkeypatch.setattr(duckdb, 'connect', connect)
    s = session_cls([data], reuse_connection=reuse)
    assert not connections  # lazy allocation
    with s:
        assert s.execute(R()).table.num_rows == 5
        assert s.execute(R.of(x=I.eq(1))).table.num_rows == 2
        assert len(connections) == (1 if reuse else 2)
    s.close()  # idempotent
    for conn in connections:
        with pytest.raises(duckdb.Error, match='closed'):
            conn.execute('SELECT 1')
    for action in (lambda: s.execute(R()), lambda: s.execute_sql('SELECT 1'),
                   lambda: s.train(Workload()), s.refresh, s.__enter__):
        with pytest.raises(RuntimeError, match='closed'):
            action()


def test_context_exception_closes_owned_connection(data):
    s = CertSkip([data], reuse_connection=True)
    with pytest.raises(ValueError, match='caller failure'):
        with s:
            s.execute(R())
            conn = s._connection
            raise ValueError('caller failure')
    with pytest.raises(duckdb.Error, match='closed'):
        conn.execute('SELECT 1')


def test_failed_stream_unregisters_and_connection_recovers(data, monkeypatch):
    original = engine._read_group
    def fail(*args):
        raise RuntimeError('simulated stream failure')
    with duckdb.connect() as conn:
        before = conn.execute('SHOW TABLES').fetchall()
        w = Workload()
        monkeypatch.setattr(engine, '_read_group', fail)
        with pytest.raises(Exception, match='simulated stream failure'):
            execute([data], R(), workload=w, connection=conn)
        assert w.snapshot() == ()
        assert conn.execute('SHOW TABLES').fetchall() == before
        monkeypatch.setattr(engine, '_read_group', original)
        assert execute([data], R(), connection=conn).table.num_rows == 5


def test_snapshot_validation_survives_reuse(data, monkeypatch):
    original = engine._read_group
    changed = False
    def mutate(reader, group):
        nonlocal changed
        result = original(reader, group)
        if not changed:
            with open(data, 'ab') as f:
                f.write(b'changed')
            changed = True
        return result
    monkeypatch.setattr(engine, '_read_group', mutate)
    with duckdb.connect() as conn:
        w = Workload()
        with pytest.raises(engine.FileChangedError):
            execute([data], R(), workload=w, connection=conn)
        assert w.snapshot() == ()
        assert conn.execute('SHOW TABLES').fetchall() == []
        assert conn.execute('SELECT 1').fetchone() == (1,)


@pytest.mark.parametrize('failure', ['register', 'query', 'cleanup', 'none'])
def test_stream_cleanup_on_all_exit_paths(failure):
    events = []
    class Stream:
        def close(self): events.append('close')
    class Connection:
        def register(self, name, stream):
            events.append('register')
            if failure == 'register': raise ValueError('register failed')
        def unregister(self, name):
            events.append('unregister')
            if failure in ('query', 'cleanup'): raise RuntimeError('cleanup failed')
    def run():
        with engine._registered_stream(Connection(), Stream(), 'owned'):
            if failure == 'query': raise ValueError('query failed')
    if failure == 'none':
        run()
    else:
        with pytest.raises(Exception, match=failure + ' failed'):
            run()
    assert events == ['register', 'unregister', 'close']


def test_reuse_with_refresh_thread_serialization_and_sql_fallback(data):
    with CertSkip([data], reuse_connection=True, epoch_size=2, window_size=4,
                  memory_budget=8192) as s:
        with ThreadPoolExecutor(max_workers=2) as pool:
            results = list(pool.map(s.execute, [R.of(x=I.eq(1))] * 8))
        assert all(r.table.num_rows == 2 for r in results)
        assert s.refresh_count == 3
        assert s.index.memory_bytes <= 8192
        assert sum(f for _, f in s.workload.snapshot()) == 4
        conn = s._connection
        assert s.execute_sql('SELECT count(*) AS n FROM certskip_input').to_pylist() == [{'n': 5}]
        assert s._connection is conn  # SQL fallback has an independent connection.


def test_cli_module_entrypoint_and_real_benchmark(tmp_path):
    for module in ('certskip.cli', 'certskip'):
        help_result = subprocess.run([sys.executable, '-m', module, 'benchmark', '--help'],
                                     capture_output=True, text=True, check=True)
        assert '--repeats' in help_result.stdout and '--budgets' in help_result.stdout
        target = tmp_path / (module + '.json')
        completed = subprocess.run([sys.executable, '-m', module, 'benchmark', '--repeats', '5',
                                    '--groups', '2', '--group-size', '20', '--budgets', '2048',
                                    '--output', str(target)], capture_output=True, text=True, check=True)
        assert json.loads(completed.stdout)['comparisons'] == 20
        report = json.loads(target.read_text())
        assert len(report['results']) == 20
        assert all(r['sample_count'] == 10 for r in report['results'])


def test_optimized_reuse_matches_fresh_across_refreshes(data):
    """Adaptive default session: reused and fresh connections give identical results/index."""
    queries = [R.of(x=I.eq(1)), R.of(x=I.eq(99)), R.of(y=I(7, 8)), R.of(x=I(1, 5))] * 6
    with OptimizedCertSkip([data], memory_budget=8192, epoch_size=4, window_size=8) as fresh, \
         OptimizedCertSkip([data], memory_budget=8192, epoch_size=4, window_size=8,
                           reuse_connection=True) as reused:
        for q in queries:
            a, b = fresh.execute(q), reused.execute(q)
            reference = execute_sql([data], 'SELECT * FROM certskip_input WHERE ' + q.sql())
            assert _rows(a.table) == _rows(b.table) == _rows(reference)
            assert a.stats.row_groups_skipped == b.stats.row_groups_skipped
            assert fresh.resident_bytes == reused.resident_bytes <= 8192
        assert fresh.refresh_count == reused.refresh_count > 0
