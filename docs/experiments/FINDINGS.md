# CertSkip experiment findings — December 4, 2026

The requested comparisons are complete using the existing production algorithms,
data generator, verifier and execution paths. Each scenario has **one million
rows and 100 row groups**, with **three performance repetitions**. The final run
finished in **4.32 minutes**. All **9,144 timed query results** matched ordinary
DuckDB SQL as row multisets; **42 tests pass**. No production code was changed.

## Greedy versus independent ranking

**Greedy did not achieve greater estimated I/O savings at any of the nine tested
scenario/budget combinations.** Both policies pruned 10.00%, 43.33% and 80.00% of
row groups in the high-overlap scenario; 1.96%, 10.00% and 27.71% in low overlap;
and 0% in random data. Estimated bytes avoided also matched exactly between
policies. [Full budget and timing table](measured/RESULTS.md).

At the largest high-overlap budget, greedy used **115,881 bytes / 320 proofs**
versus independent ranking's **173,785 bytes / 480 proofs**: **33.3% less resident
index memory** for the same **1,484,628 estimated bytes avoided per query**.
Independent selection had **27.05% redundant training benefit**; greedy had zero.
Mean per-query evaluation redundancy was 8.33% versus zero; this differs from
training redundancy because the held-out query sample and weighting differ.

The cause is visible in the selected candidate IDs: at the two smaller budgets,
the policies choose the same proofs. Broad nested rectangles already rank above
narrow ones by independent benefit per byte. At the largest budget, both have
covered every useful group/query event before independent ranking adds redundant
proofs. Greedy stops at zero marginal gain. Thus overlap alone did not create an
I/O advantage here. Disjoint candidates have no duplicated benefits to remove;
random data produced no verified empty-region certificates. The workload and seed
were not changed to manufacture a positive result.

The smaller greedy index also reduced query planning work in that largest
high-overlap case: **5.48 ms pruning versus 7.80 ms** for independent ranking.
Mean query latency was **10.76 versus 12.53 ms**. However, the ordinary adapter
without certificates averaged **9.39 ms**. Its native read time was 4.26 ms versus
0.85 ms for greedy, but certificate lookup/decoding added enough planning work to
offset the saved reads. These small cached two-column files demonstrate why
pruning percentage alone is not a speedup measurement. Timing dispersion across
repetitions is preserved in [query_summary.csv](measured/query_summary.csv).

## Static versus adaptive selection

Both start with the identical trained index and use the middle budget. The
production adaptive session sees only completed queries, refreshes every 20
queries, and retains the last 40. Query 201 changes the workload. Its first
refresh containing changed-workload evidence is before query 221.

| Scenario | Recovery after shift | Static total | Adaptive total, including refresh | Refresh cost | Additional estimated bytes avoided |
|---|---:|---:|---:|---:|---:|
| High overlap | 60 queries | 4.692 s | 26.117 s | 21.779 s | 159.1 MB |
| Low overlap | 100 queries | 4.939 s | 26.196 s | 21.354 s | 60.2 MB |
| Random | Not applicable | 3.795 s | 4.849 s | 1.062 s | 0 |

Times are means of three complete 400-query streams. Recovery is reaching 90% of
the adaptive pre-shift pruning mean for two consecutive 20-query bins; confirmation
comes 20 queries after the first qualifying bin. The recovery counts were identical
in all repetitions. Later bins still fluctuate; this criterion does not imply
permanent recovery. Static pruning remained zero after the shift.

**Adaptation recovered pruning, but the savings did not justify refresh overhead
in this experiment.** Each correlated-data refresh spent approximately 1.12–1.15 s
in preparation/verification and only 0.76–1.08 ms in selection. The existing build
rescans groups and recomputes candidate coverage; that stage dominates. These
counters combine preparation and verification, so they do not isolate native
verification from Python preparation. Across 19 refreshes per stream, high overlap
added and removed 1,440 proofs; low overlap added 2,546 and removed 2,547. Two
high-overlap refreshes changed no proofs. Every random-data refresh rebuilt an
empty index, paying overhead without gaining pruning.

## Small exact comparison

Greedy reached **100% of the optimal training benefit** on both 18-proof restricted
instances. Mean greedy/exhaustive times were **0.028/20.565 ms** for high overlap
and **0.021/11.468 ms** for low overlap. These are actual verified proofs sampled
from two groups, not a general approximation guarantee (the opt-in modified greedy selector (`certskip.selection.select_modified`) has a (1−1/e)/2 guarantee with respect to the additive cost estimate (Khuller, Moss & Naor 1999); compiled index bytes are checked separately. Plain greedy (the default) matched it on all 24 exact and 72 held-out instances ([report](modified-greedy/REPORT.md))); the exhaustive solver is
Python and greedy is native C++. [All samples](measured/optimal.csv).

## Scope and reproducibility

Byte savings are **Parquet compressed-column metadata estimates, not physical disk
I/O**. The memory budget covers the existing packed resident index, not whole-process
RSS. The random control has no real proofs, so its budgets use measured encoded
record sizes with actual metadata; those hypothetical records are never installed.
The ordinary adapter's CSV memory value is the 73-byte empty-index accounting
baseline, although execution receives no index.

This is one seed, one machine, synthetic query geometry, cached small files, 24
held-out selector query draws, and one adaptive configuration. The independent
training and evaluation samples differ; the small held-out sample can favor or
underrepresent particular query locations. The results support neither a general
I/O advantage for greedy nor a net speedup for adaptation. They identify memory
redundancy, per-query certificate decoding, and repeated verification as the
mechanisms to investigate in future work; no such redesign was made here.

The earlier validation run was discarded in full before the clean final run;
workload, seed and budget rules were unchanged. Tests ran outside final measurement.

- [Protocol, repository gaps, and execution commands](PROTOCOL.md)
- [Measured tables](measured/RESULTS.md), [environment and exact workloads](measured/manifest.json), [validation](measured/validation.json), [test output](measured/tests.txt)
- Raw CSVs: [selection](measured/selection.csv), [query samples](measured/queries.csv), [online samples](measured/adaptation.csv), [refreshes](measured/refreshes.csv), [verified candidates and coverage](measured/candidates.csv), [reference checks](measured/references.csv)
- Derived CSVs: [query summary](measured/query_summary.csv), [20-query bins](measured/adaptation_blocks.csv), [recovery and replacement totals](measured/recovery.csv)

![Pruning versus budget](measured/memory_efficiency.png)

![Actual index memory](measured/memory_consumption.png)

![Redundant benefit](measured/greedy_redundancy.png)

![Causal workload adaptation](measured/adaptation.png)

![Computational costs](measured/overhead.png)
