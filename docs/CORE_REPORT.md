# CertSkip: core architecture, algorithm and correctness

Author contribution: Suchir. These sections describe the implemented local-file
system and can be incorporated into the team report. Evaluation and related work
are separate team contributions; no general speedup or novelty claim is implied.

## Architecture

CertSkip addresses a limitation of independent column summaries: every queried
value may occur in a row group while their conjunction never occurs. It stores
verified empty multidimensional regions, each attached to one immutable Parquet
file version and row group. A query contained in such a region can skip that group.

Python owns workload collection, bounded candidate proposals, lifecycle, metadata
pruning and packed index storage. C++20 owns exact batched verification, greedy
selection, containment and Arrow row-group reads. pybind11 connects the components.
DuckDB filters an Arrow stream containing only surviving row groups. The final
result is materialized; input is streamed by group rather than collected in full.

The build pipeline snapshots observed query frequencies, proposes frequent regions
(optionally merged bounding rectangles), validates types and verifies absence by
scanning projected predicate columns. A single matching row disproves a proposal;
only exhausting a row group proves absence. Merge proposals require fresh
verification because empty endpoints do not imply an empty rectangle between them.
Verified candidates enter budgeted selection and are packed as encoded records.

At execution, ordinary conservative statistics are checked before certificate
skipping. Lookup decodes the index once per file/query and returns a transient set
of covered groups. Adaptive sessions retain a sliding query window and refresh at
epoch boundaries. Publication replaces the index only after a full successful
build, so a failed refresh cannot expose a partially built index.

## Overlap-aware selection

Let a benefit key `u=(file, row_group, query)` represent one potential read.
Its weight is query frequency times estimated compressed row-group bytes.
A certificate's coverage includes only queries fully contained by its region
and groups not already excluded by ordinary metadata. For selected set S,

```
F(S) = sum(weight(u) for u in union(coverage(c) for c in S))
gain(c | S) = sum(weight(u) for u in coverage(c) - covered(S))
score(c | S) = gain(c | S) / encoded_bytes(c)
```

The selector repeatedly chooses a positive maximum score that fits the remaining
payload budget. Ties prefer lower candidate index. After a choice, it subtracts
the record cost and marks benefit keys covered. A lazy priority queue caches upper
bounds: gains can only decrease, so a stale top is recomputed and reinserted when
another entry could rank higher. This implements greedy selection, not an exact
knapsack optimum; no optimality or approximation bound is claimed here.

The resident budget is `sizeof(index object) + sizeof(packed bytes)`. Python
subtracts empty-index overhead before passing encoded record costs to C++.
Concatenating selected records fits that remaining budget. Temporary coverage
maps, decoded records, workload history, Arrow buffers and output are outside it.
A budget below the empty index size is rejected.

### Hand-calculated overlap example

All three certificates cost 100 payload bytes; budget is 200. Benefit keys have
consistent weights wherever they appear.

| Candidate | Benefit keys and weights | Initial gain | Initial score |
| --- | --- | --- | --- |
| A | u0:500, u1:500 | 1000 | 10 |
| B | u1:500, u2:100 | 600 | 6 |
| C | u3:400 | 400 | 4 |

A is first. B's remaining gain is only 100 because u1 is already covered; C's is
400. Overlap-aware selection chooses A,C for unique savings 1400 at cost 200.
Frequency-only selection chooses A,B: unique savings 1100, although the sum of
raw gains is 1600 because u1 is counted twice. Run
`python -m examples.selector_review` to reproduce both choices, a no-fit case,
a redundant proof and deterministic ties. Values are illustrative estimated-byte
units, not benchmark measurements.

Review of `engine.py` confirms benefit identities include file, group and query;
ordinary-pruned keys are excluded. Review of `selector.cpp` confirms covered-key
deduplication, remaining-budget checks and positive-gain selection. Existing tests
also compare lazy selection with exhaustive greedy recomputation on fixed-seed
inputs, and verify packed index budget boundaries. No selector defect was found
in this review; this is evidence for the reviewed scope, not a proof of all inputs.

## Correctness invariant

For row group G and certified region R, verification establishes `G intersect R`
is empty. A query Q may use the certificate only if `Q subset R`. If a row in G
satisfied Q, it would belong to R, contradicting verification. Therefore skipping
G preserves the result multiset, including duplicate rows. Proofs from different
regions are not combined to infer coverage of a larger query.

The argument requires the same file version, SQL-consistent predicate semantics
and exact containment. Integer bounds preserve signed/unsigned extremes and open
endpoints. Strings and booleans use equality; NULL comparisons do not match.
Snapshot descriptors prevent an atomic pathname replacement from redirecting a
read; before/after identity checks detect changes under the supported filesystem
contract. Stale proofs do not prune. Persisted records are untrusted proposals
and must pass verification again. Invalid input may raise instead of producing a
result; correctness does not imply every unsupported input silently falls back.

## Limitations and integration obligations

The system supports immutable local Parquet with reliable identity/timestamps,
not remote storage or concurrent in-place mutation. Tokens are not content hashes.
Typed execution supports conjunctions over integers, strings and booleans;
general SQL explicitly uses ordinary DuckDB. Metadata byte estimates omit footers
and do not measure device I/O. Index lookup remains linear per file/query, and
memory accounting covers the resident packed index rather than total process use.

Team integration must preserve these contracts, compare full result multisets,
keep the B0-B3 timing definitions consistent and rerun validation on the final
merged revision. Performance conclusions belong to reproducible measurements,
including regressions and build/refresh overhead.
