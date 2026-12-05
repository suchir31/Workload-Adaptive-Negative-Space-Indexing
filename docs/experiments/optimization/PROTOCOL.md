# Optimization study protocol

Original findings and all original measurement artifacts remain unchanged in
`docs/experiments/measured`. `baseline-sha256.json` records their hashes and a
source snapshot in `baseline-source`. The original engine, selectors, candidate
generator and session remain executable; `OptimizedCertSkip` is an opt-in API.
The experiment asserts baseline hashes before executing each phase.

## Reproduce

```sh
.venv/bin/python -m pytest -q
MPLCONFIGDIR=/tmp/certskip-mpl .venv/bin/python -m examples.optimization_study --phase selectors
MPLCONFIGDIR=/tmp/certskip-mpl .venv/bin/python -m examples.optimization_study --phase lookup
MPLCONFIGDIR=/tmp/certskip-mpl .venv/bin/python -m examples.optimization_study --phase adaptive
MPLCONFIGDIR=/tmp/certskip-mpl .venv/bin/python -m examples.native_reference_study results/optimization-study
MPLCONFIGDIR=/tmp/certskip-mpl .venv/bin/python -m examples.analyze_optimization results/optimization-study
```

Run phases sequentially, with tests outside performance measurement. Each phase
records its arguments, environment, source hashes and elapsed time. Reuse the same
output directory for all phases. Generated Parquet files are reused across phases.
The defaults below were fixed before collecting results; no seed is selected based
on its outcome. All timings have three repetitions with seeded interleaving.

## Selector evaluation

- Existing generator, 100 row groups; 100,000 and 1,000,000 rows; seeds 71, 103, 211.
- Both correlated and independent random data. Correlated groups have exactly the
  original generator's structure, including 20% independent groups.
- Randomly placed rectangles with independently drawn widths and heights produce
  crossing, non-nested candidates. Training has 240 draws: 25% from twelve broad
  rectangles, 75% from 24 small three-by-three rectangles. Positions are sampled
  without optimizing for either selector. The broad/narrow mixture models variable
  query widths; it is a synthetic workload, not evidence of real-world prevalence.
- Sixteen held-out predicates: eight independently sampled inward singleton
  predicates from training neighborhoods and eight new spatial locations. None is
  identical to a training predicate. Results preserve the two evaluation categories.
- Both existing `queries` and `merged` candidate generators, limit 48. This exposes
  both missed useful regions and dominance by large valid hulls. No new generator
  is installed merely to obtain a greedy win.
- Same verified candidate pool and original native selector implementation for
  both policies; fixed restrictive budgets 8,192, 24,576, 65,536 bytes. Same actual
  record costs. Containment is hoisted out of group loops, with an equivalence test
  against the original preparation path. The candidate-pool CSV records training,
  evaluation, counts, non-nested overlap counts and full-pool redundancy.
- Compare evaluation pruning/estimated bytes, training union benefit, redundancy,
  memory, selection time and query latency. All cells, including ties and losses,
  remain in the raw data. No mean is substituted for an unfavorable subgroup.
- Exactly 24 small correlated-data instances: two independently sampled 18-proof
  sets per size/seed/generator pool, restricted to its first two certifiable groups.
  Alternate budgets of 25% and 40% of summed actual costs. Exhaustive feasible-subset
  search gives the exact weighted union optimum; both selectors and exact search
  run three times. The exact CSV embeds costs and coverage for independent replay.

## Query lookup ablation and cache conditions

Use both sizes, all three seeds, `merged` candidates and budgets 32,768 / 98,304
bytes. Compare ordinary execution, the original packed index, and a compiled index.
The compiled representation groups predicates by file/version and column signature,
with one row-group bitmap per distinct predicate. Matching uses the same typed
interval semantics; no JSON decoding occurs during query execution.

The matched-proof comparison compiles exactly the original selected certificates
and checks the complete resident size. If that representation cannot fit, the
budget-enforced compiled path is reported with an explicit trimmed-proof label,
including any loss in pruning; this is not silently omitted. Packing diagnostics
record the matched-proof representation's size even when it exceeds budget.

Cached runs use warm-ups and the existing local file cache. On macOS, a second
condition requests `F_NOCACHE` (constant 48 in the installed SDK) **before** creating
Parquet metadata/native readers on each snapshot descriptor. The original snapshot
identity and end-of-read mutation checks are preserved. This is an OS cache-bypass
request, **not proof of cache eviction or physical cold disk I/O**. No privileged
systemwide cache flush is attempted. True controlled cold-cache results are not
claimed. Other platforms explicitly omit the unsupported condition.

## Adaptive matrix and isolated contributions

400 successful sequential queries; a shift after query 200; epoch 20, window 40.
Original and optimized sessions train on identical initial workloads. Their index
contents may differ because the optimized session charges its proof cache and
additional metadata against the same total budget. Every refresh can observe only
the preceding successful queries; the runner asserts that exact window before
execution. Oracle results never enter the training state.

Core grid: two sizes, seeds 71 and 103, two budgets (32,768 / 98,304 bytes), correlated
data. One prespecified random-data control uses one million rows, seed 71 and
98,304 bytes. Compare ordinary execution, original static, original periodic and
full optimized adaptation in every cell. Isolate individual optimizations in the
prespecified primary cell (one million correlated rows, seed 71, 98,304 bytes):

| Variant | Hoisted benefit preparation | Proof reuse | Compiled lookup | Change/payback triggers |
|---|---|---|---|---|
| Original periodic | No | No | No | No |
| Prepared | Yes | No | No | No |
| Cache only | Yes | Yes | No | No |
| Lookup only | Yes | No | Yes | No |
| Cache + lookup | Yes | Yes | Yes | No |
| Full | Yes | Yes | Yes | Yes |

The prepared variant separates benefit recomputation improvements from proof
reuse. Lookup-only versus prepared separates query indexing from caching. Full
versus cache+lookup isolates trigger decisions. Component conclusions apply to
that primary cell; only the full implementation/baselines are tested over the
entire adaptive grid. Initial builds are recorded separately from online totals.
All per-query wall times include automatic refresh and session bookkeeping.
Correctness comparison, auditing and memory inspection occur outside timed calls.

## Invariants and budget scope

Proof reuse is keyed by absolute path, full immutable-file version token and exact
region. Complete group outcomes (both empty and nonempty) are cached in bitmaps.
New regions and invalidated files require native verification; cache eviction can
also require reverification. Updates are staged and published only after snapshot
checks and budget validation succeed. Persistence continues to reverify loaded
proofs through the existing loader; the verification cache is not persisted.

All additional resident proof/decision metadata is recursively counted: Python
container capacities, keys, file tokens, regions, bitmaps, refresh anchor, counters
and object slots. Index/state sharing is conservatively double-counted. A 512-byte
reserve covers the additional build-telemetry fields and bounds growth of scalar
decision state. Raw `resident_bytes` measures index/decision structures; add the
512-byte reservation for the conservative total charge of an optimized variant. The original bounded observation
window, session configuration, Arrow/DuckDB buffers, and temporary build/query
objects retain their original budget exclusions. This is not a process-RSS limit.

Packing deliberately retains original encoded-cost selection, then checks the
actual compiled size and trims a selected suffix if needed. Shared storage can
leave unused budget; optimizing selection for nonadditive grouped costs is outside
this bottleneck-focused change. The proof cache is capped at 25% of the total
budget, so small budgets may lose reuse opportunities.

Automatic triggers use normalized workload total-variation distance (threshold
0.2), cached possible extra coverage, and a payback estimate from past native read
time. Stable workloads and provably zero additional coverage skip rebuilding.
Costly new verification can be deferred for at most four epochs before a probe.
No future queries or future performance measurements are used. These are bounded
heuristics, not an optimal predictor; report their false economies and missed gains.

Every timed result is compared as a row multiset, including duplicates, with
ordinary DuckDB Parquet SQL. Byte savings remain compressed-column metadata
estimates, not measured physical I/O. Three repeats on one machine quantify
repeatability but do not establish broad statistical significance.

## Additional native DuckDB reference

A separate interleaved cached reference phase includes native DuckDB Parquet SQL,
the ordinary adapter, original packed indexes, and matched-proof compiled indexes
across the same lookup sizes/seeds/budgets. It also repeats the primary 400-query
adaptive case with native DuckDB, ordinary adapter, original periodic and full
optimized sessions interleaved. Every variant runs three times; both the earlier
adapter-baseline measurements and this additional stronger control are retained.
This addition tests baseline sensitivity; it does not change any workload, seed,
selector or optimization after observing results. Do not compare timings across
these phases as if paired; use the interleaved comparisons within each phase.
Native DuckDB's file opens are not covered by the adapter's F_NOCACHE wrapper, so
this extra reference is cached-only and makes no cache-bypass comparison.
