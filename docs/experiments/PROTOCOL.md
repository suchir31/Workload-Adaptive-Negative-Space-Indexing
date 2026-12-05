# CertSkip selection study

The runner reuses `generate_dataset`, `build_index_report`, both native selection
policies, `CertificateIndex`, `execute`, `execute_sql`, and the production `CertSkip`
sliding-window session. No production algorithm or data generator was changed.

The existing benchmark lacked shared candidate-pool export, held-out predicates,
size-derived budgets, redundant-benefit measurements, causal online adaptation,
replacement/recovery metrics, CSV output, and a small measured optimal comparison.
These are added in `examples/selection_experiments.py` and
`examples/analyze_selection.py`. The existing benchmark remains unchanged.

## Reproduction

From the repository root with the existing environment:

```sh
.venv/bin/python -m pytest -q
MPLCONFIGDIR=/tmp/certskip-mpl .venv/bin/python -m examples.selection_experiments \
  --groups 100 --group-size 10000 --eval-queries 24 --repeats 3 --seed 71 \
  --output results/selection-study
MPLCONFIGDIR=/tmp/certskip-mpl .venv/bin/python -m examples.analyze_selection \
  results/selection-study
```

Run tests **before**, not concurrently with, timed experiments. Install the
repository's `.[test,plot]` extras if the environment has not already been built.
The experiment uses no network. The raw candidate encodings contain absolute local
paths and file identity tokens. Recreating files or changing the output path can
slightly change encoded sizes and therefore byte budgets. Seeds, queries, file
hashes, sizes and versions are recorded in `manifest.json`.

## Fixed protocol

- Each scenario has 1,000,000 integer `(x,y)` rows in 100 Parquet groups. The
  existing correlated generator makes 80 groups diagonal (`y=x`) and 20 groups
  independent uniform random. High and low overlap use identical generated data;
  they differ only in query geometry. The random control uses all-independent
  data. The original generator, compression, row ordering and schema are retained.
- High overlap has four separated off-diagonal locations, each containing three
  nested query boxes. Low overlap has twelve mutually disjoint boxes. Random uses
  the same nested boxes as high overlap. These are synthetic regimes, not a claim
  about natural workload prevalence. No frequency, geometry or seed is tuned
  after comparing results. All candidates come from the existing `queries`
  strategy; merged candidate generation is deliberately not another variable.
- Training contains 240 seeded uniform draws from the twelve regions. Evaluation
  contains 24 independently sampled draws with the x lower bound moved inward by
  one. An assertion rejects any evaluation predicate identical to a training
  predicate. These test containment generalization within known regions, not
  unseen spatial distributions. Queries may return real rows in random groups.
- The runner intercepts the existing native selector call during an ordinary
  build to collect its verified encodings, costs and benefits. It returns all
  verified candidate IDs into a temporary, generously budgeted index. The patch
  is restored before timing. Both real policies receive those exact same arrays.
  A harness test checks payload identity with the normal production builder and
  checks predicted unique benefit against execution byte counters.
- Budgets equal the empty resident index plus 10%, 25%, and 50% of the **sum of
  actual encoded verified certificate sizes**, including duplicate coverage.
  If no proofs exist, the same three fractions use encoded hypothetical records
  with actual path, version, regions and group byte sizes. These records only set
  the control budgets; they are never installed as proofs. The control therefore
  remains measurable even when both selectors return an empty index.
- Greedy uses marginal frequency-weighted bytes per certificate byte; independent
  uses initial frequency-weighted bytes per certificate byte. Ordinary statistics
  pruning is subtracted by the existing builder when assigning benefits.
- Redundancy is `(sum of individual benefits - union benefit) / sum of individual
  benefits`; zero-benefit sets report zero. Selection CSV uses training weights;
  query CSV also records evaluation duplicate coverage. Coverage identifies a
  `(file, row group, query)` event. Row-group pruning is groups skipped / 100.
- Byte counts are **estimated compressed column-chunk bytes**, all query columns,
  excluding footers, metadata and OS cache effects. They are not measured disk
  traffic. Index bytes are the existing resident packed-object metric; process
  RSS, transient decoded certificates, Arrow buffers and candidate storage are
  outside this budget. CSVs retain pruning and native read timings to expose costs
  beneath end-to-end query latency. Selection time includes Python/native argument
  conversion, native selection and packing; preparation is reported separately.
- One warm-up query per policy precedes three timed repetitions. Each repetition
  uses identical data, queries, budget and candidates; execution order is seeded
  and interleaved. Files remain cached; no cache flushing or cold-storage claim.
  Latency means and standard deviations across the three repetition means are
  retained. Three repetitions measure repeatability, not broad statistical power.

## Causal adaptation

For each of the three scenarios, adaptation uses the middle budget, a 20-query
refresh epoch and a 40-query observation window. Both approaches start from the
**same index object** trained on the initial workload. The identical stream has
400 seeded query draws: first-location regions for queries 1–200 and axis-swapped
regions for queries 201–400. Initial training and online draws are separate.
The static index is retained; adaptive uses the unmodified production session.

Before every adaptive query, the runner asserts that session history is exactly
the preceding at most 40 completed queries. Refresh before query 201 therefore
sees only the old workload; query 221 is the first refresh with shifted evidence.
No future query is supplied to a refresh. Oracle result generation is only for
correctness and has no connection to workload or candidate selection.

Each 20-query bin reports pruning and bytes. Refresh logs report old records
removed, new records added, retained records, latest observed query, selection,
verification and total refresh time. Initial build time is stored separately and
excluded equally from the static/adaptive online totals. Online wall time includes
refresh, query execution and normal session bookkeeping, but excludes correctness
comparison and benchmark auditing. Native query elapsed time excludes refresh.

Recovery is the end of the first post-shift bin at least 90% of the adaptive mean
pruning during queries 101–200, sustained in the next bin. Confirmation is 20
queries later. A zero baseline has no recovery target. Recovery is relative to
pre-shift performance, not an oracle optimum. `recovery.csv` reports cumulative
additional bytes avoided and total runtime including refresh for each repetition.

## Optional exact comparison

Take up to 18 seeded, actual verified proofs from the first two certifiable groups,
so the tiny instance retains overlap rather than sampling unrelated groups. Use
one-third of their summed encoding sizes plus empty-index overhead. Compare native
greedy with exhaustive feasible-subset enumeration three times. Budget pruning
is exact. Report training objective quality and runtime. This is a restricted,
small instance, not a proof of global approximation quality. The exhaustive
implementation is Python and greedy is C++; timing includes language differences.
No exact instance is reported for a scenario without enough verified proofs.

## Correctness and scope

Every timed query result is compared as a full row multiset, including duplicate
counts, against standard DuckDB Parquet SQL. Both ordinary and indexed paths are
checked. Reference results are cached per predicate outside timing. Reference CSV
latency is diagnostic (includes multiset construction), not a fourth timed policy.
The production test suite additionally covers verification, stale files, predicate
containment and adaptive failure recovery.

Limitations: one seed, one machine, small compressed files, two integer columns,
synthetic empty regions, one adaptive window/epoch configuration, cached reads,
and only 24 held-out query draws per selector cell. No distributional significance,
physical-I/O reduction, peak-memory bound or general speedup is claimed. Equal
budgets do not require equal memory use: greedy can stop when no positive marginal
benefit remains. Rebuilding unchanged indexes is part of the measured adaptive
implementation, not optimized away by the harness.
