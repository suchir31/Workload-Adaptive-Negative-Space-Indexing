# Engine-isolation comparison

Run `results/engine-isolation-20261213` (copied to [measured/](measured/)). Apple M5
(arm64), warm cache, 5 repetitions, 96 KiB index. Every result was checked against A.

```bash
.venv/bin/python -m examples.engine_isolation --output results/engine-isolation-20261213
```

**Variants.**
- **A:** DuckDB `read_parquet` on the full file.
- **B:** `pyarrow.ParquetFile.read_row_groups(surviving)`, then the same SQL in DuckDB
  over the Arrow table. "Surviving" means the groups that min/max and certificates do
  not exclude.
- **B′:** B with every row group.
- **C:** CertSkip native execution, for reference.

## Results on arm64 (mean ms; p50 in measured/summary.csv)

| Dataset | Pruned | A DuckDB | B pruned→DuckDB | B′ all→DuckDB | C CertSkip native | Decode/executor gap B′−A | Pruning gain B′−B | Net B−A |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| synth 100 MB | 80.0% | 5.57 | 4.21 | 15.17 | 2.34 | +9.6 | 11.0 | −1.4 |
| synth 500 MB | 80.0% | 19.84 | 15.95 | 79.88 | 11.80 | +60.0 | 63.9 | −3.9 |
| synth 1 GB | 80.0% | 35.06 | 32.27 | 166.17 | 22.28 | +131.1 | 133.9 | −2.8 |
| NYC (high) | 86.0% | 6.52 | 4.78 | 31.41 | 3.17 | +24.9 | 26.6 | −1.7 |

**What this shows.** Decoding whole row groups into Arrow before filtering costs 2.7–4.8×
DuckDB's own scan, because DuckDB applies filters while decoding. Pruning 80–86% of
row groups almost exactly cancels that penalty: B beats A by only 1.4–3.9 ms. A pruning
system that hands whole row groups to an engine therefore gains little. The gain comes
from pruning combined with filter-aware decoding, which C does.

## The x86 loss: decomposition from existing x86 results

The existing WSL2 x86_64 `performance_benchmark` run (mean ms; see
[x86-inputs/](x86-inputs/)) used the same files. x86 could not be re-run for this task, so
this uses CertSkip's own native executor:
- executor gap = certificates-off − DuckDB;
- pruning gain = certificates-off − certificates-on.

| Dataset | x86 off | x86 on | x86 DuckDB | Executor gap | Pruning gain | Net on − DuckDB | arm64 executor gap | arm64 pruning gain | arm64 net |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 100 MB | 21.22 | 12.16 | 13.26 | +8.0 | 9.1 | **−1.1 (win)** | −2.0 | 1.8 | −3.7 |
| 500 MB | 113.71 | 60.60 | 53.45 | +60.3 | 53.1 | **+7.1 (loss)** | +2.6 | 12.3 | −9.7 |
| 1 GB | 259.00 | 132.41 | 93.99 | +165.0 | 126.6 | **+38.4 (loss)** | +10.5 | 24.5 | −14.0 |

The arm64 columns come from `results/performance-20261204`.

**Conclusion.**
- **The x86 losses come entirely from decode and executor cost, not from pruning.**
  On x86, CertSkip's native scan of the whole file is 2.1–2.8× slower than DuckDB at
  500 MB and 1 GB. Pruning recovers 47–49% of the certificates-off time (53 ms and
  127 ms), but not the 60 ms and 165 ms executor gap.
- On arm64 the native executor is within 10.5 ms of DuckDB, so the same pruning wins.
- Pruning was identical on both platforms (80%).
- Caveat: we did not run the A/B/B′ engine-isolation variants on x86, so the
  pyarrow-to-DuckDB path is characterized only on arm64.
