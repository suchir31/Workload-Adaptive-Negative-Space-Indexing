"""Opt-in selection variants. The default selector (_native.select) is unchanged.

`select_modified` is the modified greedy of Khuller, Moss and Naor ("The budgeted
maximum coverage problem", Inf. Process. Lett. 70(1):39-45, 1999): return the
better of the greedy solution and the best single feasible candidate, by covered
weight. The certificate objective is weighted coverage (every (file, row group,
query) benefit key counts once with a fixed weight), so it is a budgeted maximum
coverage instance with additive candidate costs. For that problem, KMN prove a
(1 - 1/e)/2 ~ 0.316 approximation ratio for this algorithm; the bound applies to
the selection problem as modelled (additive record costs), not to quantities the
model does not include, such as shared compiled-index metadata.
"""
from . import _native


def coverage_value(benefits, ids):
    covered = {}
    for i in ids:
        covered.update(benefits[i])
    return sum(covered.values())


def best_singleton(costs, benefits, budget):
    best, value = None, 0.0
    for i, (c, b) in enumerate(zip(costs, benefits)):
        v = sum(b.values())
        if c <= budget and v > value:
            best, value = i, v
    return best, value


def select_modified(costs, benefits, budget):
    """max(greedy, best feasible singleton) by covered weight; ties keep greedy."""
    greedy = list(_native.select(costs, benefits, budget, True))
    best, value = best_singleton(costs, benefits, budget)
    if best is not None and value > coverage_value(benefits, greedy):
        return [best]
    return greedy


def coverage_upper_bound(costs, benefits, budget):
    """A valid upper bound on the optimal covered weight.

    min(total weight coverable by all candidates, fractional knapsack over standalone
    benefits). Standalone benefit over-counts overlap, so the knapsack LP optimum
    bounds the coverage optimum.
    """
    union = coverage_value(benefits, range(len(benefits)))
    items = sorted(((sum(b.values()), c) for c, b in zip(costs, benefits) if c <= budget),
                   key=lambda t: t[0] / t[1], reverse=True)
    room, frac = budget, 0.0
    for v, c in items:
        if room <= 0:
            break
        take = min(1.0, room / c)
        frac += take * v
        room -= take * c
    return min(union, frac)
