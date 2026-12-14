"""Produce the detailed findings from saved final NYC measurements (no queries run)."""
import argparse
import csv
import json
import statistics as st
from pathlib import Path


def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('--output',type=Path,default=Path('results/final-nyc-taxi'))
    root=p.parse_args().output
    raw=json.loads((root/'raw.json').read_text())
    manifest=json.loads((root/'manifest.json').read_text())
    rows=raw['queries'];builds=raw['builds']
    summary=list(csv.DictReader((root/'summary.csv').open()))
    lines=['# Final frozen Phase3: NYC Taxi evaluation','',
        f"Completed {manifest['checked_queries']:,} timed result checks: **{manifest['correctness_mismatches']} mismatches**, no charged memory-budget violations. Core source hashes and dataset hash remained unchanged.",'',
        '## Method','',
        f"Existing NYC TLC January 2024 yellow-taxi data: {manifest['rows']:,} rows, {manifest['row_groups']} row groups, {manifest['file_bytes']:,} bytes. Source and preparation command: `HANDOVER.md`. Full SHA-256: `{manifest['sha256']}`. Schema, distributions, source hash, environment and complete query streams are in `manifest.json`.",'',
        'Five repetitions after untimed warm-up. Every query interleaves all four variants in seeded shuffled order; scenario/budget order is also shuffled each repetition. All queries use SELECT *, with exact duplicate-preserving result verification outside timers. Native DuckDB reuses a connection and view. Static and adaptive start from the same training workload and candidate settings; static refresh is disabled with an epoch longer than the stream. The disabled baseline is an untrained final session with refresh disabled; ordinary Parquet statistics and all execution optimizations remain enabled.', '',
        'The historical rare-route workload supplies eight training routes (5–50 total trips each). Evaluation adds VendorID=2, so training and evaluation predicates differ. High coverage samples these routes; partial alternates these with the eight most frequent routes; zero uses only frequent routes (8,766–21,883 trips each). These labels describe initial training coverage, not guaranteed adaptive coverage. The shift stream has 400 queries, changing after query 200 to the next eight rare routes in lexicographic order. No measured adaptive session sees future query history. Stationary streams have 40 queries. Seed=71; candidate strategy=queries, candidate limit=48, window=40, adaptive epoch=20. No query was removed based on its outcome.', '',
        '## Query latency and pruning','',
        'p50/p95 pool the repeated query samples and **include synchronous refresh costs**. Speedup is native DuckDB p50 divided by variant p50. A value below 1 is slower than DuckDB. Cert pruning excludes groups pruned by ordinary statistics. DuckDB row-group counts are not instrumented and are reported as NA.', '',
        '| KiB | Workload | Variant | p50 ms | p95 ms | Speedup | Cert pruning % |',
        '|---:|---|---|---:|---:|---:|---:|']
    for s in summary:
        prune=f"{float(s['certificate_pruning_pct']):.2f}" if s['certificate_pruning_pct'] else 'NA'
        lines.append(f"| {int(s['budget'])//1024} | {s['scenario']} | {s['variant']} | {float(s['p50_ms']):.3f} | {float(s['p95_ms']):.3f} | {float(s['speedup_p50']):.2f}× | {prune} |")
    lines+=['','## Workload shift: total cost and recovery','',
        'Times below are means over five complete 400-query streams; total includes refresh, but excludes the separately reported initial build and correctness checks. Recovery is the end of the first post-shift 20-query block reaching 90% of pre-shift certificate pruning, sustained in the next block. A missing recovery means it was not demonstrated within the stream. Peak charged memory is the maximum observed after a build or query, not transient allocator peak or process RSS.','',
        '| KiB | Variant | Total s | Initial build s | Refresh s | Post-shift pruning % | Recovery queries by repetition | Peak charged bytes |',
        '|---:|---|---:|---:|---:|---:|---|---:|']
    for s in summary:
        if s['scenario']!='shift':continue
        post=f"{float(s['post_shift_pruning_pct']):.2f}" if s['post_shift_pruning_pct'] else 'NA'
        lines.append(f"| {int(s['budget'])//1024} | {s['variant']} | {float(s['total_seconds_per_rep']):.3f} | {float(s['build_seconds']):.3f} | {float(s['refresh_seconds_per_rep']):.3f} | {post} | {s['recovery_queries']} | {s['peak_observed_charged_bytes']} |")
    lines+=['','## Causes, unfavorable results and limits','']
    for b in (32768,98304):
        def get(sc,v):return next(s for s in summary if int(s['budget'])==b and s['scenario']==sc and s['variant']==v)
        h,d,z,a,n=[get(sc,v) for sc,v in [('high','static'),('high','disabled'),('zero','static'),('shift','adaptive'),('shift','static')]]
        lines.append(f"- **{b//1024} KiB:** static high-coverage p50 is {float(d['p50_ms'])/float(h['p50_ms']):.2f}× faster than disabled pruning, versus {float(h['speedup_p50']):.2f}× native DuckDB. Zero-coverage static speedup is {float(z['speedup_p50']):.2f}× native. Adaptive shift execution totals {float(a['total_seconds_per_rep']):.3f} s versus static {float(n['total_seconds_per_rep']):.3f} s, with {float(a['refresh_seconds_per_rep']):.3f} s spent refreshing.")
    def cell(b,sc,v):
        return next(s for s in summary if int(s['budget'])==b and s['scenario']==sc and s['variant']==v)
    for b in (32768,98304):
        hs=[r for r in rows if r['budget']==b and r['scenario']=='high' and r['variant']=='static']
        ps,pa=cell(b,'partial','static'),cell(b,'partial','adaptive')
        transition=next(r for r in rows if r['budget']==b and r['scenario']=='shift' and r['variant']=='adaptive' and r['rep']==1 and r['query']==221)
        lines.append(f"- {b//1024} KiB static high coverage: {hs[0]['selected']} certificates, {hs[0]['index_bytes']:,} index bytes, {max(r['charged'] for r in hs):,} charged session bytes; mean {st.mean(r['groups_skipped'] for r in hs):.3f}/60 groups skipped including statistics and {st.mean(r['estimated_bytes_avoided'] for r in hs):,.0f} estimated compressed bytes avoided per query. At shift query 221 in repetition 1, adaptation retains {transition['selected']} certificates with {transition['charged']:,} charged bytes.")
        lines.append(f"- {b//1024} KiB partial coverage: adaptive total {float(pa['total_seconds_per_rep']):.3f} versus static {float(ps['total_seconds_per_rep']):.3f} seconds. Certificate pruning is {float(pa['certificate_pruning_pct']):.2f}% adaptive versus {float(ps['certificate_pruning_pct']):.2f}% static. A refresh from a short mixed history need not improve the next queries.")
    p32,p96=cell(32768,'partial','duckdb'),cell(98304,'partial','duckdb')
    lines += [
        '- The static selected pool fits both budgets, so the larger budget does not improve its coverage. During the mixed-history shift transition the larger budget retains more certificates, consistent with faster recovery. This does not establish that the full 96 KiB is required.',
        f"- Partial-workload medians are unstable because exactly half the queries are cheap rare routes and half are expensive frequent routes. Native p50 changes from {float(p32['p50_ms']):.3f} to {float(p96['p50_ms']):.3f} ms across budget-labelled runs although DuckDB has no index budget. Do not interpret this as a memory-budget effect. Its whole-stream totals are much closer ({float(p32['total_seconds_per_rep']):.3f} versus {float(p96['total_seconds_per_rep']):.3f} seconds). All samples are retained.",
        '- Zero-coverage speedups are execution-engine benefits: compare the disabled baseline directly with indexed variants. Certificates contribute no measured pruning there and add construction cost.'
    ]
    execution_bypasses=sum(r['path']=='duckdb' for r in rows if r['variant']!='duckdb')
    index_bypasses=sum(r['adaptive_index_bypassed'] for r in rows if r['variant']=='adaptive')
    lines += [f'- Automatic execution routing to DuckDB occurred on **{execution_bypasses}** CertSkip queries. Adaptive index bypass was active on **{index_bypasses}** adaptive queries; these are different mechanisms. This 62.3 MB file is below the frozen 256 MiB execution-bypass threshold, even when native execution is slower.',
        '- Rare route pairs are absent from many row groups even when individual-column min/max statistics overlap their values. Their conjunction certificates therefore avoid reading whole groups. Frequent routes occur widely and the initially trained rare-route certificates do not cover them. Sparse output materialization and batching can benefit the disabled baseline too; the static-versus-disabled comparison isolates the additional certificate benefit.',
        '- Adaptive refresh incurs verification and selection costs after observed workload changes. Recovery is measured from actual certificate skips, not inferred from a refresh event. Benefits should be judged by the whole-stream totals including refresh, and by initial build cost for short-lived sessions.',
        '- Warm OS cache, one machine, one month, one seed and five repetitions. The rare-route test is deliberately a coverage stress case inherited from the existing benchmark, not a traffic-weighted production workload. Frequent routes provide a control with no initial certificate coverage. No cold-storage or physical disk I/O claims are supported. Estimated bytes avoided are compressed row-group estimates, not measured physical I/O.',
        '- Budget checks use the frozen implementation\'s charged accounting (index, reader metadata, refresh state and reserve). Query results, query-history containers, DuckDB memory and temporary allocations are outside that charge; this does not establish a whole-process memory cap. The raw CSV includes index bytes and charged session bytes separately.',
        '- DuckDB uses its default optimizer and parallelism; Phase3 uses its frozen defaults. Both return full rows. Index construction is reported separately and is not amortized into query p50. The correctness oracle and verification can influence caches between timed calls; all variants are interleaved under the same procedure.', '',
        '## Reproduce','',
        '```bash',
        'MPLCONFIGDIR=/tmp/certskip-mpl .venv/bin/python -m examples.final_nyc_taxi --output results/final-nyc-taxi-reproduction --repeats 5',
        '.venv/bin/python -m examples.final_nyc_report --output results/final-nyc-taxi-reproduction',
        '```','',
        'The runner refuses to overwrite an existing output directory. It reuses the existing dataset, workload helper, result checker and frozen session. No core implementation or previous experimental artifact was changed.','',
        'Files: `queries.csv`, `builds.csv`, `raw.json`, `summary.csv`, `manifest.json`, `repetitions.csv`, `latency.png`, `pruning.png`, `adaptive_recovery.png`. Raw row-group read/skip counts, estimated bytes avoided, bypass reason and correctness status are retained per query.']
    if 'test_suite' in manifest:
        lines += ['', 'Validation after benchmarking: **'+manifest['test_suite']['result']+'** (`tests.txt`).', manifest.get('environment_notes','')]
    (root/'FINDINGS.md').write_text('\n'.join(lines)+'\n')
    reps=[]
    for b,sc,v,rep in sorted({(r['budget'],r['scenario'],r['variant'],r['rep']) for r in rows}):
        rs=[r for r in rows if (r['budget'],r['scenario'],r['variant'],r['rep'])==(b,sc,v,rep)]
        ws=sorted(r['seconds'] for r in rs)
        reps.append(dict(budget=b,scenario=sc,variant=v,rep=rep,total_seconds=sum(ws),p50_ms=1000*st.median(ws),p95_ms=1000*ws[int(.95*(len(ws)-1))]))
    with (root/'repetitions.csv').open('w',newline='') as f:
        w=csv.DictWriter(f,fieldnames=list(reps[0]));w.writeheader();w.writerows(reps)


if __name__=='__main__':main()
