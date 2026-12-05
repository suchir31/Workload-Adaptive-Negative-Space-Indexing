"""Additional interleaved native DuckDB control; preserves all earlier measurements."""
import argparse
from dataclasses import asdict
import json
from pathlib import Path
import random
from time import perf_counter

from certskip import OptimizedCertSkip, CertSkip, CompiledIndex, execute, execute_sql
from certskip.experiments import _rows
from certskip.optimized import prepare, pack
from examples.optimization_study import data_file, diverse, expected, save, make_session
from examples.selection_experiments import templates, workload


def run(root):
    root=Path(root);records=[]
    for rows in (100000,1000000):
        for seed in (71,103,211):
            path=data_file(root,rows,seed,'correlated');w,queries=diverse(seed)
            cs,bs,*_=prepare([str(path)],w,48,'merged');truth=expected(path,queries)
            for budget in (32768,98304):
                original,_=pack(cs,bs,budget,compiled=False)
                compiled=CompiledIndex(original.certificates())
                label='compiled_same_proofs'
                if compiled.memory_bytes>budget:
                    compiled,_=pack(cs,bs,budget,compiled=True);label='compiled_budget_trimmed'
                variants={'ordinary_adapter':None,'original':original,label:compiled,'native_duckdb':None}
                for name,ix in variants.items():
                    q=queries[0]
                    table=execute_sql([path],'SELECT * FROM certskip_input WHERE '+q.sql()) if name=='native_duckdb' else execute([path],q,ix).table
                    assert _rows(table)==truth[q]
                for rep in range(1,4):
                    for qi,q in enumerate(queries,1):
                        names=list(variants);random.Random(seed+rep+qi).shuffle(names)
                        for name in names:
                            start=perf_counter()
                            table=execute_sql([path],'SELECT * FROM certskip_input WHERE '+q.sql()) if name=='native_duckdb' else execute([path],q,variants[name]).table
                            elapsed=perf_counter()-start
                            assert _rows(table)==truth[q]
                            records.append(dict(experiment='lookup',rows=rows,seed=seed,budget_bytes=budget,
                                repetition=rep,policy=name,query_id=qi,wall_seconds=elapsed,refresh_seconds=0,
                                resident_bytes=variants[name].memory_bytes if variants[name] else 0,correct=True))
                save(root/'native_reference.csv',records)
                print('native lookup',rows,seed,budget,flush=True)
    rows,seed,budget=1000000,71,98304
    path=data_file(root,rows,seed,'correlated')
    rng=random.Random(seed+3);base=templates('high_overlap');shift=templates('high_overlap',True)
    stream=[rng.choice(base if i<200 else shift) for i in range(400)]
    rng=random.Random(seed+1);train=workload([rng.choice(base) for _ in range(240)])
    truth=expected(path,stream)
    for rep in range(1,4):
        sessions={name:make_session(name,path,budget) for name in ('original_periodic','full')}
        for s in sessions.values():
            s.train(train);assert _rows(execute([path],stream[0],s.index).table)==truth[stream[0]]
        execute_sql([path],'SELECT * FROM certskip_input WHERE '+stream[0].sql())
        execute([path],stream[0])
        for qi,q in enumerate(stream,1):
            names=['original_periodic','full','ordinary_adapter','native_duckdb'];random.Random(seed+rep+qi).shuffle(names)
            for name in names:
                s=sessions.get(name);before=s.refresh_count if s else 0
                if s:assert s.workload.snapshot()==workload(stream[max(0,qi-41):qi-1]).snapshot()
                start=perf_counter()
                if name=='native_duckdb':table=execute_sql([path],'SELECT * FROM certskip_input WHERE '+q.sql())
                elif name=='ordinary_adapter':table=execute([path],q).table
                else:table=s.execute(q).table
                elapsed=perf_counter()-start
                assert _rows(table)==truth[q]
                resident=s.resident_bytes if isinstance(s,OptimizedCertSkip) else s.index.memory_bytes if s else 0
                assert resident<=budget
                records.append(dict(experiment='adaptive',rows=rows,seed=seed,budget_bytes=budget,
                    repetition=rep,policy=name,query_id=qi,wall_seconds=elapsed,
                    refresh_seconds=s.last_build.total_seconds if s and s.refresh_count!=before else 0,
                    resident_bytes=resident,correct=True))
            if qi%100==0:print('native adaptive',rep,qi,flush=True)
        save(root/'native_reference.csv',records)


if __name__=='__main__':
    p=argparse.ArgumentParser(description=__doc__);p.add_argument('directory',nargs='?',default='results/optimization-study')
    args=p.parse_args();started=perf_counter();run(args.directory)
    import hashlib,platform,sys
    Path(args.directory,'manifest-native.json').write_text(json.dumps(dict(seconds=perf_counter()-started,
        python=sys.version,platform=platform.platform(),repeats=3,read_mode='cached',
        note='Additional control; earlier lookup/adaptive phases retained in full.',
        source_sha256=hashlib.sha256(Path(__file__).read_bytes()).hexdigest()),indent=2))
    print('DONE native',perf_counter()-started,flush=True)
