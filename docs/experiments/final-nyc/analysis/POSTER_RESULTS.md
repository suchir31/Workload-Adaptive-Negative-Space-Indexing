# Verified poster results

Primary Mac, warm cache; final NYC Taxi: 2.965M trips, 60 row groups, five repetitions.

- NYC high coverage, 96 KiB: initial build **87.86 ms**; estimated mean/median break-even against disabled: **17 / 16 queries**. First measured crossings: **[16, 17, 18, 17, 16]** (None = not observed).
- NYC high coverage, 96 KiB: initial build **87.86 ms**; estimated mean/median break-even against duckdb: **42 / 32 queries**. First measured crossings: **[None, 39, 38, None, 40]** (None = not observed).
- zero: **0.00%** certificate pruning, **0.985×** same-engine p50 speedup, **-1.50%** latency reduction (negative = overhead); **-3.34%** same-engine p95 reduction.
- partial: **42.96%** certificate pruning, **0.990×** same-engine p50 speedup, **-1.03%** latency reduction (negative = overhead); **1.93%** same-engine p95 reduction.
- high: **85.25%** certificate pruning, **2.191×** same-engine p50 speedup, **54.36%** latency reduction (negative = overhead); **33.57%** same-engine p95 reduction.
- NYC shift, 96 KiB: adaptive mean total including initial build and refresh **2.823 s**, versus DuckDB **3.460 s** for 400 queries.
- Historical Mac synthetic study: covered execution beats DuckDB in all 20 size/repetition comparisons (10 MB–1 GB); no-coverage 500 MB/1 GB is slower in all 10 comparisons. Keep this stage separate from final NYC sessions.
- High-coverage indexing gain is consistent: same-engine p50 speedup spans **2.143–2.224×** across five repetitions. Partial and zero do not show a consistent p50 indexing gain.

Use the vector PDFs for printing. Error bars are observed five-run ranges, not confidence intervals. No exact pruning threshold is established. Partial workload medians are mixture-sensitive; zero-coverage DuckDB speedups are execution-path benefits. Synthetic results are a separate historical execution study. No physical I/O or universal speedup claim.
