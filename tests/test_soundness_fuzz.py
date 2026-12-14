"""Fast version of examples/soundness_fuzz.py (the full run uses 1,000,000 cases)."""
import tempfile

from examples.soundness_fuzz import MUTANTS, run_file


def test_fuzz_no_wrong_skips_and_every_mutant_caught():
    totals = dict(cases=0, wrong=0, disagree=0, cert=0)
    caught = {m: 0 for m in MUTANTS}
    with tempfile.TemporaryDirectory() as work:
        for i in range(60):
            r = run_file((i, 7, 100, work, 0.3))
            totals['cases'] += r['cases']
            totals['wrong'] += r['wrong']
            totals['disagree'] += r['model_disagreements']
            totals['cert'] += r['cert_skips']
            assert r['float_rejected'] == r['float_attempts']
            for m in MUTANTS:
                caught[m] += r['mutant_wrong'][m]
    assert totals['cases'] == 6000
    assert totals['wrong'] == 0
    assert totals['disagree'] == 0          # reference model == native planner
    assert totals['cert'] > 0               # certificates actually fired
    assert all(caught[m] > 0 for m in MUTANTS), caught
