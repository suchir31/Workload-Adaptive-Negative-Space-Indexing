# Modified greedy selection with a worst-case guarantee

Run `results/modified-greedy-20261213` (copied to [measured/](measured/)). Commit
0603a65.

```bash
.venv/bin/python -m examples.modified_greedy_study --output results/modified-greedy-20261213   # 33 s
```

## Variant

`certskip.selection.select_modified(costs, benefits, budget)` returns whichever of two
selections covers more weight:
- the existing greedy selection (`_native.select`, unchanged);
- the best single feasible candidate.

It is opt-in; no default changed.

**Why the guarantee applies.** The selection objective is weighted coverage: each
(file, row group, query) benefit key counts once, with a fixed weight. Candidate costs
are additive record sizes. So this is the budgeted maximum coverage problem. The native
greedy is the form analysed by Khuller, Moss and Naor: it ranks candidates by marginal
weight per byte, adds a candidate if it fits, and continues.

**Citation.** S. Khuller, A. Moss, J. Naor. *The budgeted maximum coverage problem.*
Information Processing Letters 70(1):39–45, 1999.

**Exact guarantee.**
- KMN prove a ratio of **(1 − 1/e)/2 ≈ 0.316** for this modified greedy.
- They also stated (1 − 1/√e) ≈ 0.393, but that proof had a gap. It was later closed by
  Tang et al., "Revisiting Modified Greedy Algorithm for Monotone Submodular
  Maximization with a Knapsack Constraint", Proc. ACM Meas. Anal. Comput. Syst.
  (SIGMETRICS) 2021, arXiv:2008.05391.
- **Check that paper's exact constant before citing it.** Safe wording: "at least
  (1 − 1/e)/2 [KMN99]".
- Plain greedy has no constant-factor guarantee under a budget: a cheap small item can
  crowd out one large item (see `tests/test_selection_modified.py`).

**Scope.** The bound is on the selection model, with additive record costs. Compiled
bitmap packing and shared metadata are outside that model.

## Results

### 24 exact instances

These are the 18-proof instances from `docs/experiments/optimization/measured/exact.csv`.
They were re-run from their stored costs, benefits and budgets, and the optimum was
recomputed exhaustively. It matched the stored optimum in 24/24.

| Policy | Mean fraction of optimum | Minimum |
|---|---:|---:|
| Greedy | 0.9961 | 0.9419 |
| **Modified greedy** | **0.9961** | **0.9419** |
| Independent ranking | 0.8999 | 0.7143 |

The singleton was chosen in 0 of 24 instances.

### 72 held-out selector configurations

These are 2 sizes × 3 seeds × 2 data modes × 2 generators × 3 budgets. Pools were
rebuilt from the hash-checked data files, and greedy and independent held-out pruning
matched the historical `selector_summary.csv` in 72/72 cells.

| Policy | Held-out pruning, mean % | Held-out bytes vs greedy (win / tie / loss) | Certified lower bound on fraction of optimum: mean | min |
|---|---:|---|---:|---:|
| Greedy | 13.02 | — | 0.923 | 0.679 |
| **Modified greedy** | **13.02** | 0 / 72 / 0 | **0.923** | **0.679** |
| Independent ranking | 11.73 | greedy vs independent: 13 / 59 / 0 | 0.900 | 0.560 |

- **Lower bound.** No exact optimum is available at this size (800–4,005 proofs). The
  bound is training value divided by min(union of all coverage, fractional knapsack
  over standalone benefits), so the true fraction of optimum is at least this value.
  The 18 cells with no verified proofs (1M-row independent data) are excluded.
- **By budget, greedy lower bound (mean / min):**
  - 8 KiB: 0.965 / 0.959;
  - 24 KiB: 0.992 / 0.985;
  - 64 KiB: 0.812 / 0.679.

  At 64 KiB the relaxation is loosest, because overlap is greatest there.
- The singleton was chosen in 0 of 72 cells.

**Conclusion.**
- On every instance measured, modified greedy is identical to greedy. It costs one extra
  linear scan.
- What it adds is a provable worst-case ratio of at least (1 − 1/e)/2 for the selection
  problem. The empirical quality of the selector is unchanged.
