"""Matched adaptive-only rerun; immutable baseline inputs, separate output per stage."""
import argparse
import csv
from dataclasses import asdict
import hashlib
import json
from pathlib import Path
import platform
import random
import sys
from time import perf_counter
from unittest.mock import patch

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq
import certskip.optimized as opt
from certskip import CertSkip, OptimizedCertSkip, execute
from certskip.experiments import _rows
from examples.optimization_study import expected, save
from examples.selection_experiments import templates, workload

BASE = Path('docs/experiments/optimization/measured')
DATA = Path('results/optimization-study')


def read(path):
    with path.open() as f:return list(csv.DictReader(f))


def digest(path):return hashlib.sha256(path.read_bytes()).hexdigest()


def cases():
    return sorted({(int(r['rows']),int(r['seed']),int(r['budget_bytes']),r['mode'])
                   for r in read(BASE/'adaptive_summary.csv')})


def sequence(seed):
    base=templates('high_overlap'); shifted=templates('high_overlap', True)
    rng=random.Random(seed+3)
    stream=[rng.choice(base if i<200 else shifted) for i in range(400)]
    rng=random.Random(seed+1)
    return workload([rng.choice(base) for _ in range(240)]),stream


def session(name,path,budget):
    options=dict(memory_budget=budget,epoch_size=20,window_size=40,candidate_strategy='queries')
    if name in ('original_static','original_periodic'):
        return CertSkip([path],reuse_connection=False,**options)
    return OptimizedCertSkip([path],reuse=True,lookup=True,triggers=name=='full',**options)


def memory(s, building=False):
    if isinstance(s,OptimizedCertSkip):
        resident=s.resident_bytes
        # Published-state scope; candidate/coverage/Arrow buffers and concurrent
        # old/new state during a build remain outside this original budget contract.
        charged=resident+s.RESERVE+(s.BUILD_TEMPORARY if building else 0)
    else:resident=charged=s.index.memory_bytes
    assert charged<=s.options['memory_budget'], (charged,s.options['memory_budget'])
    return resident,charged


def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('--output',required=True,type=Path)
    p.add_argument('--scope',choices=['primary','all'],default='all')
    args=p.parse_args();root=args.output.resolve()
    root.mkdir(parents=True,exist_ok=True)
    if (root/'queries.csv').exists() or (root/'manifest.json').exists():
        p.error('Output already contains measurements; choose a new directory')
    old_hashes={str(path):digest(path) for path in BASE.rglob('*') if path.is_file()}
    source_hashes={str(path):digest(path) for path in
        [Path('certskip/optimized.py'),Path('certskip/engine.py'),Path('certskip/session.py'),Path(__file__)]}
    selected_cases=cases()
    if args.scope=='primary':selected_cases=[(1000000,71,98304,'correlated')]
    # Indexed reference preserves the original per-query pruning baseline.
    old_static={(int(r['rows']),int(r['seed']),int(r['budget_bytes']),r['mode'],int(r['query_id'])):
                 (int(r['row_groups_skipped']),int(r['estimated_bytes_skipped']))
                for r in read(BASE/'adaptive.csv') if r['policy']=='original_static'}
    old_hash_by_data={(int(r['rows']),int(r['seed']),r['mode']):r['data_sha256']
                      for r in read(BASE/'candidate_pools.csv')}
    rows_out=[];builds=[];events=[];inputs=[];started=perf_counter()
    # Capture positive proof reuse separately from verification outcomes (the latter
    # also include nonempty regions). Instrumentation time stays in measured costs.
    original_prepare=opt.prepare
    monitor={}
    def audited_prepare(*a,**kw):
        before=a[5] if len(a)>5 else kw.get('cache')
        out=original_prepare(*a,**kw)
        audit_start=perf_counter()
        key_fn=getattr(opt,'_cache_key',lambda path,version,region:(path,version,region))
        present={}
        reused=0
        for c in out[0]:
            logical=(c.path,c.version,c.region)
            if logical not in present:
                present[logical]=before is not None and key_fn(*logical) in before
            reused+=present[logical]
        assert len(out[0])-reused<=out[-1][2] and reused<=out[-1][3]
        monitor.update(new_positive=len(out[0])-reused,reused_positive=reused,
                       audit_seconds=perf_counter()-audit_start)
        return out
    def record_build(s,name,meta,rep,qi):
        stat=s.last_build;resident,charged=memory(s,building=True)
        is_opt=isinstance(s,OptimizedCertSkip)
        builds.append(dict(**meta,repetition=rep,policy=name,before_query=qi,
            latest_observation=qi-1 if qi else 0,resident_bytes=resident,peak_charged_bytes=charged,
            new_verified_proofs=monitor['new_positive'] if is_opt else stat.certificates_verified,
            reused_verified_proofs=monitor['reused_positive'] if is_opt else 0,
            pairs_verified=getattr(stat,'pairs_verified',stat.candidates*stat.row_groups_verified),
            pairs_reused=getattr(stat,'pairs_reused',0),
            audit_seconds=monitor['audit_seconds'] if is_opt else 0,
            cache_bytes=getattr(stat,'cache_bytes',0),
            **{k:v for k,v in asdict(stat).items() if k not in ('policy','pairs_verified','pairs_reused','cache_bytes')}))
    with patch.object(opt,'prepare',audited_prepare):
        for n,seed,budget,mode in selected_cases:
            path=(DATA/f'{mode}-{n}-{seed}.parquet').resolve()
            assert digest(path)==old_hash_by_data[n,seed,mode], 'Historical dataset changed'
            md=pq.ParquetFile(path).metadata
            assert md.num_rows==n and md.num_row_groups==100
            training,stream=sequence(seed)
            truth=expected(path,stream)
            serialized=[q.to_dict() for q in stream]
            meta=dict(rows=n,seed=seed,budget_bytes=budget,mode=mode)
            inputs.append(dict(**meta,path=str(path),data_sha256=digest(path),
                training=[(q.to_dict(),f) for q,f in training.snapshot()],queries=serialized,
                query_sha256=hashlib.sha256(json.dumps(serialized,sort_keys=True).encode()).hexdigest()))
            for rep in range(1,4):
                sessions={name:session(name,path,budget) for name in
                          ('original_static','original_periodic','cache_lookup','full')}
                for name,s in sessions.items():
                    s.train(training);record_build(s,name,meta,rep,0)
                    assert _rows(execute([path],stream[0],s.index).table)==truth[stream[0]]
                for qi,q in enumerate(stream,1):
                    order=list(sessions);random.Random(seed+rep+qi).shuffle(order)
                    for name in order:
                        s=sessions[name];count=s.refresh_count
                        boundary=name!='original_static' and s._pending>=20
                        if name!='original_static':
                            assert s.workload.snapshot()==workload(stream[max(0,qi-41):qi-1]).snapshot()
                        start=perf_counter()
                        result=execute([path],q,s.index) if name=='original_static' else s.execute(q)
                        wall=perf_counter()-start
                        assert _rows(result.table)==truth[q]
                        resident,charged=memory(s)
                        if name=='original_static':
                            assert (result.stats.row_groups_skipped,result.stats.estimated_bytes_skipped)==old_static[n,seed,budget,mode,qi]
                        refresh=0
                        if s.refresh_count!=count:
                            record_build(s,name,meta,rep,qi);refresh=s.last_build.total_seconds
                        if boundary:
                            events.append(dict(**meta,repetition=rep,policy=name,before_query=qi,
                                latest_observation=qi-1,refreshed=s.refresh_count!=count,
                                reason=s.refresh_reason if isinstance(s,OptimizedCertSkip) else 'periodic'))
                        rows_out.append(dict(**meta,repetition=rep,policy=name,query_id=qi,block=(qi-1)//20+1,
                            wall_seconds=wall,refresh_seconds=refresh,selected_certificates=len(s.index),
                            index_bytes=s.index.memory_bytes,resident_bytes=resident,charged_bytes=charged,
                            correct=True,**asdict(result.stats)))
                    if qi%100==0:print(meta,'rep',rep,'query',qi,flush=True)
                for s in sessions.values():s.close()
                save(root/'queries.csv',rows_out);save(root/'builds.csv',builds);save(root/'decisions.csv',events)
    assert all(digest(Path(f))==h for f,h in old_hashes.items()), 'Historical artifact changed'
    assert all(digest(Path(f))==h for f,h in source_hashes.items()), 'Implementation changed during timing'
    (root/'manifest.json').write_text(json.dumps(dict(scope=args.scope,repeats=3,seconds=perf_counter()-started,
        cases=inputs,source_sha256=source_hashes,preserved_baseline_sha256=old_hashes,
        python=sys.version,platform=platform.platform(),pyarrow=pa.__version__,duckdb=duckdb.__version__,
        connection_mode='fresh for every query; reuse disabled',
        memory_scope='Published resident proof/decision structures plus 512-byte scalar/telemetry reserve; builds additionally charge 512 bytes. This is not RSS or total allocation peak; candidate/coverage pools, Arrow/DuckDB and old/new staging are excluded.'),indent=2))
    print('DONE',len(rows_out),'queries',perf_counter()-started,flush=True)


if __name__=='__main__':main()
