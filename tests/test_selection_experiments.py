"""Check the experiment harness against public production behavior."""
from examples.selection_experiments import prepare, select, coverage, templates, narrowed, workload
from certskip.engine import build_index_report, execute, CertificateIndex
from certskip.experiments import generate_dataset


def test_captured_pool_matches_production_and_real_savings(tmp_path):
    path = tmp_path / 'data.parquet'
    generate_dataset(path, groups=10, group_size=100)
    queries = templates('high_overlap')
    w = workload(queries * 2)
    pool, _ = prepare(path, w)
    budget = CertificateIndex().memory_bytes + sum(pool['costs']) // 2
    for overlap, policy in ((True, 'overlap'), (False, 'frequency')):
        captured, ids, _ = select(pool, budget, overlap)
        public = build_index_report([path], w, budget, policy=policy).index
        assert captured._payload == public._payload
        predicted, raw, redundancy = coverage(pool, ids)
        actual = sum(2 * (execute([path], q, captured).stats.estimated_bytes_skipped -
                          execute([path], q).stats.estimated_bytes_skipped) for q in queries)
        assert predicted == actual
        assert raw >= predicted
        assert 0 <= redundancy <= 1


def test_evaluation_regions_are_held_out_and_contained():
    for scenario in ('high_overlap', 'low_overlap', 'random'):
        train = templates(scenario)
        evaluation = [narrowed(q) for q in train]
        assert not set(train) & set(evaluation)
        from certskip import _native
        assert all(_native.covers(t.to_dict(), e.to_dict()) for t,e in zip(train,evaluation))
