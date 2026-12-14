# CertSkip vs. competing data-skipping indexes: summary findings

**85,520 timed queries:**
- 0 wrong results;
- 0 incorrectly skipped row groups;
- 320 budget overruns, all adaptive CertSkip at 16 KiB, at most 138 B over.

Baselines: min/max, composite Bloom, grid occupancy, workload-independent certificates,
static and adaptive CertSkip, and DuckDB. Every index uses the same execution engine.
Budgets range from 16 to 256 KiB. The baselines are lightweight implementations written
for this study, not reproductions of published systems.

## Where CertSkip wins: real data with recurring queries (NYC Taxi, 96 KiB)

| | Pruning | Memory | P50 |
|---|---:|---:|---:|
| **Static CertSkip** | **86.8%** | **10 KB** | **2.60 ms** |
| Grid occupancy | 62.0% | 33 KB | 3.66 ms |
| Composite Bloom | 60.7% | 98 KB | 4.45 ms |
| Workload-independent certificates | 41.5% | 98 KB | 4.66 ms |
| Min/max | 0.4% | — | 7.45 ms |
| DuckDB | — | — | 6.62 ms |

- CertSkip achieves **4.5× more pruning per KiB than the grid**, and **14× more than Bloom**.
- It holds **86.8% even at 16 KiB**, where the grid reaches 48% and Bloom 7%.
- Build cost is recovered after **96 queries** against min/max and **121** against DuckDB.

## Where it doesn't

- **Coarse synthetic correlation:** a **312-byte 2×2 grid ties CertSkip** at 80% pruning
  and 0.7 ms.
- **Workload shift:** the grid, being workload-independent, never loses pruning. Static
  CertSkip drops to 52%. Adaptive CertSkip recovers in **40 queries** (77.6% after the
  shift).
- **Point-equality lookups:** **Bloom filters are fastest** (0.53 ms against 0.63 ms).
  They are useless for ranges (0–7%).
- **Independent data, or values in every row group:** **nothing prunes**. CertSkip adds
  ~0.1 ms at most.

## What drives the gains

- **Workload-driven candidates:** with the same verifier and selector, workload-
  independent tiles reach 41.5% against 86.8% on NYC.
- **Pruning, not the engine:** min/max on the same executor is slower than DuckDB on NYC
  (7.45 against 6.62 ms). CertSkip's 2.9× comes from skipping data.

## Defensible claim

On real, skewed data with recurring multi-column predicates, workload-driven absence
certificates give the most pruning per byte of the indexes tested. Grids are as good when
the correlation is coarse or the workload shifts. Bloom filters are better for
point-equality lookups.
