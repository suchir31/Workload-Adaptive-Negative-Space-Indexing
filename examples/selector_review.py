"""Executable hand calculation: python -m examples.selector_review."""
from certskip import _native


def main():
    # Keys identify distinct (file, row group, query) reads, not certificates.
    # Values represent frequency * estimated compressed row-group bytes.
    costs = [100, 100, 100]
    benefits = [{0: 500, 1: 500}, {1: 500, 2: 100}, {3: 400}]
    budget = 200  # Payload budget after subtracting empty-index overhead.
    overlap = _native.select(costs, benefits, budget, True)
    frequency = _native.select(costs, benefits, budget, False)
    assert overlap == [0, 2]
    assert frequency == [0, 1]
    for selected in (overlap, frequency):
        assert sum(costs[i] for i in selected) <= budget
    assert _native.select(costs, benefits, 99, True) == []
    assert _native.select([100, 100], [{0: 500}, {0: 500}], 200, True) == [0]
    assert _native.select([100, 100], [{0: 500}, {1: 500}], 100, True) == [0]
    print("Initial benefit/byte: A=10, B=6, C=4; select A.")
    print("After A: B adds 100/100=1; C adds 400/100=4; select C.")
    print("Overlap: A,C; unique savings=1400; payload bytes=200/200.")
    print("Frequency: A,B; unique savings=1100 (raw sum=1600 double-counts 500).")
    print("PASS: overlap, budget, redundant proof and deterministic tie checks.")


if __name__ == "__main__":
    main()
