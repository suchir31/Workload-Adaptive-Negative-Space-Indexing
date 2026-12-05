"""Reproducible broad selector study and before/after optimization ablations.

Run phases separately or --phase all. Defaults are the published experiment grid.
All variants and unfavorable outcomes are retained. No production baselines changed.
"""
import argparse
from collections import Counter
from contextlib import contextmanager
import csv
from dataclasses import asdict
import hashlib
import json
import os
from pathlib import Path
import platform
import random
import sys
from time import perf_counter
from unittest.mock import patch

import pyarrow as pa
import pyarrow.parquet as pq
import duckdb
from certskip import CertSkip, OptimizedCertSkip, CompiledIndex, _native
import certskip.engine as engine
from certskip.engine import Workload, CertificateIndex, execute, execute_sql
from certskip.optimized import prepare, pack
from certskip.experiments import generate_dataset, _rows
from certskip.predicates import Interval as I, Region as R
from examples.selection_experiments import templates, workload


def save(path, rows):
    if rows:
        with path.open('w',newline='') as f:
            w=csv.DictWriter(f,fieldnames=list(rows[0]));w.writeheader();w.writerows(rows)


def diverse(seed):
    rng=random.Random(seed)
    broad=[R.of(x=I(x,x+w),y=I(y,y+h)) for x,y,w,h in
           [(rng.randrange(2,25),rng.randrange(52,75),rng.randrange(8,25),rng.randrange(8,25)) for _ in range(12)]]
    small=[R.of(x=I(x,x+2),y=I(y,y+2)) for x,y in
           [(rng.randrange(2,47),rng.randrange(52,97)) for _ in range(24)]]
    events=[rng.choice(broad if rng.random()<.25 else small) for _ in range(240)]
    # Independent sample, new predicates: 50% within training neighborhoods, 50% new locations.
    evaluation=[]
    for j in range(16):
        if j<8:
            q=rng.choice(small); d=dict(q.terms)
            evaluation.append(R.of(x=I.eq(d['x'].lower+1),y=I.eq(d['y'].lower+1)))
        else:
            evaluation.append(R.of(x=I.eq(rng.randrange(2,49)),y=I.eq(rng.randrange(52,99))))
    assert not set(events)&set(evaluation)
    return workload(events), evaluation


def data_file(root, rows, seed, mode):
    path=root/f'{mode}-{rows}-{seed}.parquet'
    if not path.exists():
        generate_dataset(path,mode=mode,groups=100,group_size=rows//100,seed=seed)
    return path.resolve()


def expected(path,queries):
    return {q:_rows(execute_sql([path],'SELECT * FROM certskip_input WHERE '+q.sql())) for q in dict.fromkeys(queries)}


def checked(result, truth):
    assert _rows(result.table)==truth


def union_value(benefits, ids):
    combined={};raw=0
    for i in ids:
        raw+=sum(benefits[i].values());combined.update(benefits[i])
    unique=sum(combined.values())
    return unique,(raw-unique)/raw if raw else 0


def nonnested_overlap(candidates):
    count=0
    for i,a in enumerate(candidates):
        for b in candidates[i+1:]:
            if a.covers(b) or b.covers(a):continue
            # Study generator has closed integer rectangles with both dimensions.
            da,db=dict(a.terms),dict(b.terms)
            if da.keys()==db.keys() and all(max(da[k].lower,db[k].lower)<=min(da[k].upper,db[k].upper) for k in da):count+=1
    return count


def exact(cs, bs, seed, instance, metadata, out):
    eligible_groups=sorted({c.row_group for c in cs})[:2]
    eligible=[i for i,c in enumerate(cs) if c.row_group in eligible_groups]
    if len(eligible)<18:return
    ids=sorted(random.Random(seed+instance).sample(eligible,18))
    costs=[len(cs[i].encode()) for i in ids]; benefits=[bs[i] for i in ids]
    budget=int(sum(costs)*(.25 if instance%2==0 else .4))
    for rep in range(1,4):
        timings={};values={}
        for name,overlap in [('greedy',True),('independent',False)]:
            start=perf_counter(); selected=_native.select(costs,benefits,budget,overlap)
            timings[name]=perf_counter()-start;values[name]=union_value(benefits,selected)[0]
        best=0; nodes=0
        start=perf_counter()
        def search(i,cost,covered):
            nonlocal best,nodes
            nodes+=1
            if cost>budget:return
            if i==18:
                best=max(best,sum(covered.values()));return
            search(i+1,cost,covered)
            search(i+1,cost+costs[i],covered|benefits[i])
        search(0,0,{})
        optimal_seconds=perf_counter()-start
        assert values['greedy']<=best and values['independent']<=best
        out.append(dict(**metadata,instance=instance,repetition=rep,n=18,budget_bytes=budget,
            greedy=values['greedy'],independent=values['independent'],optimal=best,
            greedy_quality=values['greedy']/best if best else 1,
            independent_quality=values['independent']/best if best else 1,
            greedy_seconds=timings['greedy'],independent_seconds=timings['independent'],
            optimal_seconds=optimal_seconds,nodes=nodes,source_ids=json.dumps(ids),
            costs=json.dumps(costs),benefits=json.dumps(benefits)))


def selectors(args,root):
    samples=[]; pools=[]; optimal=[]; instances=0
    for rows in args.sizes:
        for seed in args.seeds:
            w,queries=diverse(seed)
            for mode in ('correlated','independent'):
                path=data_file(root,rows,seed,mode)
                truth=expected(path,queries)
                for strategy in ('queries','merged'):
                    meta=dict(rows=rows,seed=seed,mode=mode,strategy=strategy)
                    cs,bs,cache,tokens,metrics=prepare([str(path)],w,48,strategy)
                    costs=[len(c.encode()) for c in cs]
                    regions=list(dict.fromkeys(c.region for c in cs))
                    total, redundancy=union_value(bs,range(len(bs)))
                    pools.append(dict(**meta,candidate_regions=metrics[0],verified_proofs=len(cs),
                        verified_regions=len(regions),nonnested_overlap_pairs=nonnested_overlap(regions),
                        all_pool_redundancy=redundancy,training_queries=json.dumps([(q.to_dict(),f) for q,f in w.snapshot()]),
                        evaluation_queries=json.dumps([q.to_dict() for q in queries]),
                        data_sha256=hashlib.sha256(path.read_bytes()).hexdigest()))
                    # Restrictive fixed byte budgets: same absolute budgets across policies/scenarios.
                    for budget in args.selector_budgets:
                        indexes={}; selections={}
                        for name,overlap in [('greedy',True),('independent',False)]:
                            ids=_native.select(costs,bs,budget-CertificateIndex().memory_bytes,overlap)
                            ix=CertificateIndex();ix._payload=b''.join(cs[i].encode() for i in ids)
                            assert ix.memory_bytes<=budget
                            indexes[name]=ix;selections[name]=ids
                            checked(execute([path],queries[0],ix),truth[queries[0]])
                        for rep in range(1,4):
                            timing={}
                            order=['greedy','independent'];random.Random(seed+rep).shuffle(order)
                            for name in order:
                                start=perf_counter();ids=_native.select(costs,bs,budget-CertificateIndex().memory_bytes,name=='greedy')
                                timing[name]=perf_counter()-start;assert ids==selections[name]
                            for qi,q in enumerate(queries):
                                order=['greedy','independent'];random.Random(seed+rep+qi).shuffle(order)
                                for name in order:
                                    result=execute([path],q,indexes[name]);checked(result,truth[q])
                                    value,red=union_value(bs,selections[name])
                                    samples.append(dict(**meta,budget_bytes=budget,repetition=rep,policy=name,query_id=qi,
                                        evaluation_kind='inward' if qi<8 else 'new_location',
                                        index_bytes=indexes[name].memory_bytes,selected=len(selections[name]),
                                        train_unique_bytes=value,train_redundancy=red,
                                        selection_seconds=timing[name],correct=True,**asdict(result.stats)))
                    # Exactly two instances per correlated pool: 2 sizes * 3 seeds * 2 strategies * 2 = 24.
                    if mode=='correlated':
                        for _ in range(2):
                            exact(cs,bs,seed,instances,meta,optimal);instances+=1
                    save(root/'selector_queries.csv',samples);save(root/'candidate_pools.csv',pools);save(root/'exact.csv',optimal)
                    print('selectors',meta,'complete',flush=True)


@contextmanager
def read_mode(mode):
    if mode=='cached':
        yield;return
    if sys.platform!='darwin':
        raise RuntimeError('This controlled cache-bypass experiment requires macOS F_NOCACHE')
    import fcntl
    @contextmanager
    def snapshot(path):
        with open(path,'rb') as handle:
            fcntl.fcntl(handle.fileno(),48,1)  # F_NOCACHE from the local SDK sys/fcntl.h.
            version=engine._version(handle)
            parquet=pq.ParquetFile(handle)
            reader=_native.Reader(handle.fileno())
            yield parquet,version,reader
            if engine._version(handle)!=version:raise engine.FileChangedError('File changed')
    with patch.object(engine,'_snapshot',snapshot):yield


def lookup_study(args,root):
    samples=[];packing=[]
    modes=['cached']+(['cache_bypass_requested'] if sys.platform=='darwin' else [])
    for rows in args.sizes:
        for seed in args.seeds:
            path=data_file(root,rows,seed,'correlated')
            w,queries=diverse(seed)
            truth=expected(path,queries)
            cs,bs,*_=prepare([str(path)],w,48,'merged')
            for budget in args.lookup_budgets:
                original,ids=pack(cs,bs,budget,compiled=False)
                fast=CompiledIndex(original.certificates())
                # Same selected proofs; do not silently drop records for this ablation.
                fits=fast.memory_bytes<=budget
                packing.append(dict(rows=rows,seed=seed,budget_bytes=budget,original_bytes=original.memory_bytes,
                                    compiled_bytes=fast.memory_bytes,fits=fits,proofs=len(original)))
                variants={'ordinary':None,'original':original}
                if fits:
                    variants['compiled_same_proofs']=fast
                else:
                    trimmed,_=pack(cs,bs,budget,compiled=True)
                    variants['compiled_budget_trimmed']=trimmed
                for mode in modes:
                    with read_mode(mode):
                        for ix in variants.values():checked(execute([path],queries[0],ix),truth[queries[0]])
                        for rep in range(1,4):
                            for qi,q in enumerate(queries):
                                names=list(variants);random.Random(seed+rep+qi).shuffle(names)
                                for name in names:
                                    start=perf_counter();result=execute([path],q,variants[name]);wall=perf_counter()-start
                                    checked(result,truth[q])
                                    samples.append(dict(rows=rows,seed=seed,budget_bytes=budget,read_mode=mode,
                                        repetition=rep,policy=name,query_id=qi,index_bytes=variants[name].memory_bytes if variants[name] else 0,
                                        wall_seconds=wall,correct=True,**asdict(result.stats)))
                save(root/'lookup.csv',samples);save(root/'packing.csv',packing)
                print('lookup',rows,seed,budget,'complete',flush=True)


def make_session(name,path,budget):
    options=dict(memory_budget=budget,epoch_size=20,window_size=40,candidate_strategy='queries')
    if name in ('original_periodic','original_static'):return CertSkip([path],**options)
    flags={'prepared':(False,False,False),'cache_only':(True,False,False),
           'lookup_only':(False,True,False),'cache_lookup':(True,True,False),'full':(True,True,True)}
    reuse,lookup,triggers=flags[name]
    return OptimizedCertSkip([path],reuse=reuse,lookup=lookup,triggers=triggers,**options)


def adaptation(args,root):
    samples=[];builds=[];decisions=[]
    cases=[(rows,seed,budget,'correlated') for rows in args.sizes for seed in args.seeds[:2] for budget in args.lookup_budgets]
    cases.append((max(args.sizes),args.seeds[0],max(args.lookup_budgets),'independent'))
    for rows,seed,budget,mode in cases:
        path=data_file(root,rows,seed,mode)
        rng=random.Random(seed+3)
        base=templates('high_overlap');shift=templates('high_overlap',True)
        stream=[rng.choice(base if i<200 else shift) for i in range(400)]
        train_rng=random.Random(seed+1);train=workload([train_rng.choice(base) for _ in range(240)])
        truth=expected(path,stream)
        meta=dict(rows=rows,seed=seed,budget_bytes=budget,mode=mode)
        for rep in range(1,4):
            names=['original_static','original_periodic','full']
            # Isolate every optimization on a prespecified primary cell; evaluate
            # the full implementation and untouched baselines across the full grid.
            if rows==max(args.sizes) and seed==args.seeds[0] and budget==max(args.lookup_budgets) and mode=='correlated':
                names += ['prepared','cache_only','lookup_only','cache_lookup']
            sessions={name:make_session(name,path,budget) for name in names}
            for name,s in sessions.items():
                report=s.train(train)
                builds.append(dict(**meta,repetition=rep,policy=name,before_query=0,added=len(s.index),removed=0,
                    resident_bytes=s.resident_bytes if isinstance(s,OptimizedCertSkip) else s.index.memory_bytes,
                    pairs_verified=getattr(report.stats,'pairs_verified',report.stats.candidates*report.stats.row_groups_verified),
                    pairs_reused=getattr(report.stats,'pairs_reused',0),cache_bytes=getattr(report.stats,'cache_bytes',0),
                    **{k:v for k,v in asdict(report.stats).items() if k not in ('pairs_verified','pairs_reused','cache_bytes','policy')}))
                checked(execute([path],stream[0],s.index),truth[stream[0]])
            checked(execute([path],stream[0]),truth[stream[0]])
            for qi,q in enumerate(stream,1):
                names=['ordinary']+list(sessions);random.Random(seed+rep+qi).shuffle(names)
                for name in names:
                    s=sessions.get(name)
                    refresh_before=s.refresh_count if s else 0
                    is_boundary=s is not None and name!='original_static' and s._pending>=s.epoch_size
                    old={c.encode() for c in s.index.certificates()} if is_boundary else set()
                    if s is not None and name!='original_static':
                        assert s.workload.snapshot()==workload(stream[max(0,qi-41):qi-1]).snapshot()
                    start=perf_counter()
                    if name=='ordinary':result=execute([path],q)
                    elif name=='original_static':result=execute([path],q,s.index)
                    else:result=s.execute(q)
                    wall=perf_counter()-start
                    checked(result,truth[q])
                    resident=s.resident_bytes if isinstance(s,OptimizedCertSkip) else s.index.memory_bytes if s else 0
                    assert resident<=budget
                    refresh_seconds=0
                    if s and s.refresh_count!=refresh_before:
                        new={c.encode() for c in s.index.certificates()};stats=s.last_build
                        refresh_seconds=stats.total_seconds
                        builds.append(dict(**meta,repetition=rep,policy=name,before_query=qi,added=len(new-old),removed=len(old-new),
                            resident_bytes=resident,pairs_verified=getattr(stats,'pairs_verified',stats.candidates*stats.row_groups_verified),
                            pairs_reused=getattr(stats,'pairs_reused',0),cache_bytes=getattr(stats,'cache_bytes',0),
                            **{k:v for k,v in asdict(stats).items() if k not in ('pairs_verified','pairs_reused','cache_bytes','policy')}))
                    if is_boundary:
                        decisions.append(dict(**meta,repetition=rep,policy=name,before_query=qi,latest_observation=qi-1,
                            refreshed=s.refresh_count!=refresh_before,reason=s.refresh_reason if isinstance(s,OptimizedCertSkip) else 'periodic'))
                    samples.append(dict(**meta,repetition=rep,policy=name,query_id=qi,block=(qi-1)//20+1,
                        wall_seconds=wall,refresh_seconds=refresh_seconds,index_bytes=s.index.memory_bytes if s else 0,
                        resident_bytes=resident,correct=True,**asdict(result.stats)))
                if qi%100==0:print('adaptive',meta,'rep',rep,'query',qi,flush=True)
            save(root/'adaptive.csv',samples);save(root/'builds.csv',builds);save(root/'decisions.csv',decisions)


def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('--phase',choices=['all','selectors','lookup','adaptive'],default='all')
    p.add_argument('--output',default='results/optimization-study')
    p.add_argument('--sizes',type=int,nargs='+',default=[100000,1000000])
    p.add_argument('--seeds',type=int,nargs='+',default=[71,103,211])
    p.add_argument('--selector-budgets',type=int,nargs='+',default=[8192,24576,65536])
    p.add_argument('--lookup-budgets',type=int,nargs='+',default=[32768,98304])
    args=p.parse_args();root=Path(args.output).resolve();root.mkdir(parents=True,exist_ok=True)
    baseline=json.loads(Path('docs/experiments/baseline-sha256.json').read_text())
    assert all(hashlib.sha256(Path(f).read_bytes()).hexdigest()==h for f,h in baseline.items())
    for name in ('engine.py','session.py','predicates.py','candidates.py'):
        assert Path('certskip',name).read_bytes()==Path('docs/experiments/baseline-source/certskip',name).read_bytes()
    started=perf_counter()
    for name,fn in [('selectors',selectors),('lookup',lookup_study),('adaptive',adaptation)]:
        if args.phase in ('all',name):fn(args,root)
    (root/f'manifest-{args.phase}.json').write_text(json.dumps(dict(arguments=vars(args),repeats=3,
        seconds=perf_counter()-started,python=sys.version,platform=platform.platform(),pyarrow=pa.__version__,
        duckdb=duckdb.__version__,cold_read_note='F_NOCACHE requested on macOS; cache eviction and physical disk traffic not established. No true cold-cache claim.',
        source_sha256={str(p):hashlib.sha256(p.read_bytes()).hexdigest() for p in
                       [Path('certskip/optimized.py'),Path('examples/optimization_study.py')] }),indent=2))
    print('DONE',args.phase,perf_counter()-started,flush=True)


if __name__=='__main__':main()
