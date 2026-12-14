from certskip.selection import coverage_upper_bound, coverage_value, select_modified
from certskip import _native


def test_singleton_beats_greedy():
    # Classic bad case for ratio greedy: a cheap small item crowds out a large one.
    costs, benefits, budget = [1, 10], [{0: 2.0}, {1: 10.0}], 10
    assert coverage_value(benefits, _native.select(costs, benefits, budget, True)) == 2.0
    assert select_modified(costs, benefits, budget) == [1]


def test_keeps_greedy_when_better_and_bound_is_valid():
    costs = [2, 2, 3]
    benefits = [{0: 4.0, 1: 1.0}, {1: 1.0, 2: 3.0}, {3: 3.0}]
    sel = select_modified(costs, benefits, 4)
    assert sel == list(_native.select(costs, benefits, 4, True))
    assert coverage_value(benefits, sel) <= coverage_upper_bound(costs, benefits, 4)
