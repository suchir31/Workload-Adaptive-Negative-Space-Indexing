import json
from contextlib import contextmanager

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from certskip import (OptimizedCertSkip, CompiledIndex, Interval as I, Region as R,
                      Workload, execute, build_index, save_index, load_index)
from certskip.engine import Certificate, _snapshot
from certskip.experiments import _rows
from certskip.optimized import pack, prepare, resident_size


def work(*qs):
    w = Workload()
    for q in qs:
        w.observe(q)
    return w


@pytest.fixture
def data(tmp_path):
    p = tmp_path/'data.parquet'
    pq.write_table(pa.table({'x': list(range(20)), 'y': list(range(20))}),p,row_group_size=10)
    return p


def test_reuse_and_new_candidates(data):
    a,b = R.of(x=I(1,3), y=I(5,7)), R.of(x=I(11,13), y=I(15,17))
    s=OptimizedCertSkip([data],memory_budget=30000,candidate_strategy='queries')
    first=s.train(work(a))
    assert first.stats.pairs_verified==2
    second=s.train(work(a,a))
    assert second.stats.pairs_verified==0 and second.stats.pairs_reused==2
    third=s.train(work(a,b))
    assert third.stats.pairs_verified==2 and third.stats.pairs_reused==2
    assert s.resident_bytes<=30000
    assert _rows(s.execute(a).table)==_rows(execute([data],a).table)


def test_cache_negative_outcomes_avoid_empty_rebuild(data):
    q=R.of(x=I(0,19))
    s=OptimizedCertSkip([data],epoch_size=2,window_size=2,memory_budget=30000,candidate_strategy='queries',triggers=True)
    s.train(work(q))
    assert len(s.index)==0
    for _ in range(8):s.execute(q)
    assert s.refresh_count==1 and s.skipped_refreshes==3
    report=s.refresh()
    assert report.stats.pairs_verified==0 and len(s.index)==0


def test_file_replacement_invalidates_cache_and_lookup(data):
    q=R.of(x=I.eq(2), y=I.eq(7))
    s=OptimizedCertSkip([data],epoch_size=1,memory_budget=30000,candidate_strategy='queries')
    s.train(work(q))
    assert len(s.index)>0
    replacement=data.with_name('replacement.parquet')
    pq.write_table(pa.table({'x':[2], 'y':[7]}),replacement)
    replacement.replace(data)
    # Query safety does not depend on an epoch/refresh: old token cannot prune.
    assert execute([data],q,s.index).table.num_rows==1
    report=s.train(work(q))
    assert report.stats.pairs_verified==1 and report.stats.pairs_reused==0
    assert len(s.index)==0
    assert s.execute(q).table.num_rows==1


def test_failed_snapshot_does_not_publish_cache_or_index(data,monkeypatch):
    import certskip.optimized as opt
    from certskip import FileChangedError
    a,b=R.of(x=I.eq(2),y=I.eq(7)),R.of(x=I.eq(3),y=I.eq(8))
    s=OptimizedCertSkip([data],memory_budget=30000,candidate_strategy='queries')
    s.train(work(a))
    old_index=s.index
    old_cache=dict(s._optimization.cache)
    original=opt._snapshot
    @contextmanager
    def fail(path):
        with original(path) as snapshot:
            yield snapshot
            raise FileChangedError('simulated mutation after verification')
    monkeypatch.setattr(opt,'_snapshot',fail)
    with pytest.raises(FileChangedError):s.train(work(a,b))
    assert s.index is old_index and s._optimization.cache==old_cache


def test_compiled_lookup_types_endpoints_extra_columns_and_persistence(tmp_path):
    p=tmp_path/'typed.parquet'
    pq.write_table(pa.table({'x':pa.array([0,2**64-1],type=pa.uint64()),
                            's':['a','b'],'b':[True,False]}),p,row_group_size=1)
    qs=[R.of(x=I(1,2)),R.of(s=I.eq('missing')),R.of(b=I.eq(True),s=I.eq('b'))]
    original=build_index([p],work(*qs))
    compiled=CompiledIndex(original.certificates())
    with _snapshot(str(p.resolve())) as (_,version,_):
        for q in qs+[R(),R.of(x=I(1,2,False,False),s=I.eq('a')),R.of(s=I.eq('a'))]:
            assert original.matching_groups(str(p.resolve()),version,q)==compiled.matching_groups(str(p.resolve()),version,q)
            assert _rows(execute([p],q,compiled).table)==_rows(execute([p],q).table)
    saved=tmp_path/'index.json'
    save_index(compiled,saved)
    loaded=load_index(saved,[p])
    assert len(loaded)==len(compiled)
    assert compiled.memory_bytes==resident_size(compiled)


@pytest.mark.parametrize('budget',[4096,8192,32768])
def test_budget_cache_eviction_and_accounting(data,budget):
    qs=[R.of(x=I.eq(i),y=I.eq(i+1)) for i in range(15)]
    s=OptimizedCertSkip([data],memory_budget=budget,candidate_strategy='queries',epoch_size=2,window_size=4)
    s.train(work(*qs))
    for q in qs:
        assert _rows(s.execute(q).table)==_rows(execute([data],q).table)
        assert s.resident_bytes<=budget
    # Both proof caches and refresh anchors/tokens are charged, not just index bytes.
    assert s.resident_bytes>s.index.memory_bytes
    if budget==4096:assert len(s._optimization.cache)<=len(qs)


def test_unchanged_useful_index_and_causal_shift(data):
    a,b=R.of(x=I.eq(2),y=I.eq(7)),R.of(x=I.eq(12),y=I.eq(17))
    s=OptimizedCertSkip([data],epoch_size=2,window_size=2,memory_budget=30000,candidate_strategy='queries',triggers=True)
    s.train(work(a))
    for _ in range(4):s.execute(a)
    assert s.refresh_count==1
    s.execute(b)
    assert dict(s.workload.snapshot())=={a:1,b:1}
    s.execute(b)
    # Every automatic refresh is driven only by the successful history.
    for _ in range(12):s.execute(b)
    assert dict(s.workload.snapshot())=={b:2}
    assert any(c.region==b for c in s.index.certificates())
    assert s.refresh_count<8


def test_no_decoding_on_query(data,monkeypatch):
    q=R.of(x=I.eq(2),y=I.eq(7))
    s=OptimizedCertSkip([data],memory_budget=30000,candidate_strategy='queries')
    s.train(work(q))
    def fail(*args):raise AssertionError('query decoded a certificate')
    monkeypatch.setattr(Certificate,'decode',fail)
    s.execute(q)
    s.execute(R.of(x=I.eq(2)))


def test_cached_and_uncached_pools_identical(data):
    qs=[R.of(x=I(i,i+1),y=I(i+3,i+4)) for i in range(5)]
    first=prepare([str(data)],work(*qs))
    second=prepare([str(data)],work(*qs),cache=first[2])
    assert [c.encode() for c in first[0]]==[c.encode() for c in second[0]]
    assert first[1]==second[1]
    assert second[-1][2]==0


def test_hoisted_preparation_matches_original_builder(tmp_path):
    from examples.optimization_study import diverse
    from certskip.experiments import generate_dataset
    from unittest.mock import patch
    from certskip import _native, build_index_report
    path=tmp_path/'diverse.parquet'
    generate_dataset(path,groups=5,group_size=100,seed=103)
    w,_=diverse(103)
    captured={}
    def capture(costs,benefits,budget,overlap):
        captured.update(costs=costs,benefits=benefits)
        return list(range(len(costs)))
    with patch.object(_native,'select',capture):
        old=build_index_report([path],w,10**8,candidate_limit=48,candidate_strategy='merged')
    cs,bs,*_=prepare([str(path)],w,48,'merged')
    assert [c.encode() for c in old.index.certificates()]==[c.encode() for c in cs]
    for overlap in (True,False):
        for budget in (1000,4000,16000):
            assert _native.select(captured['costs'],captured['benefits'],budget,overlap)==_native.select(captured['costs'],bs,budget,overlap)


def test_compiled_budget_fallback_and_failed_automatic_refresh(data,monkeypatch):
    from certskip.optimized import pack
    q=R.of(x=I.eq(2),y=I.eq(7))
    cs,bs,*_=prepare([str(data)],work(q))
    ix,ids=pack(cs,bs,512,compiled=True)
    assert ix.memory_bytes<=512  # Individual rich predicates can exceed serialized costs.
    s=OptimizedCertSkip([data],epoch_size=1,memory_budget=30000,triggers=False)
    s.train(work(q));s.execute(q)
    old=s.index
    def fail(*a,**kw):raise RuntimeError('failed refresh')
    monkeypatch.setattr(s,'train',fail)
    with pytest.raises(RuntimeError):s.execute(q)
    assert s.index is old and s._pending==1 and len(s._history)==1


def test_compiled_cost_pack_shares_region_state(data):
    qs=[R.of(x=I.eq(i),y=I.eq(i+1)) for i in range(15)]
    cs,bs,*_=prepare([str(data)],work(*qs))
    from certskip.optimized import compiled_certificate_costs
    costs=compiled_certificate_costs(cs)
    assert len(costs)==len(cs)
    assert sum(costs)>=0


def test_compiled_cost_pack_is_exact_and_default_is_cache_lookup(data):
    qs=[R.of(x=I.eq(i),y=I.eq(i+1)) for i in range(15)]
    cs,bs,*_=prepare([str(data)],work(*qs))
    ix,ids=pack(cs,bs,4096,compiled=True)
    assert ix.memory_bytes<=4096
    assert isinstance(ids,list)
    s=OptimizedCertSkip([data],memory_budget=30000,candidate_strategy='queries')
    assert s._optimization.reuse and s._optimization.lookup
    assert s._optimization.triggers is False


def test_compiled_native_containment_agree_across_random_boundaries(data):
    from certskip import _native
    from random import Random
    rng=Random(983)
    regions=[]
    for _ in range(100):
        lo=rng.randrange(-5,10);hi=lo+rng.randrange(1,10)
        regions.append(R.of(x=I(lo,hi,bool(rng.randrange(2)),bool(rng.randrange(2)))))
    for region in regions:
        c=Certificate(str(data),(1,2,3,4,5),0,region,100)
        ix=CompiledIndex([c])
        for query in regions:
            assert bool(ix.matching_groups(str(data),(1,2,3,4,5),query))==_native.covers(region.to_dict(),query.to_dict())


def test_reserved_bytes_cover_additional_telemetry(data):
    from dataclasses import fields
    from certskip.engine import BuildStats
    s=OptimizedCertSkip([data],memory_budget=30000,candidate_strategy='queries')
    q=R.of(x=I.eq(2),y=I.eq(7))
    stats=s.train(work(q)).stats
    baseline=BuildStats(**{f.name:getattr(stats,f.name) for f in fields(BuildStats)})
    additional=max(0,resident_size(stats)-resident_size(baseline))
    # Reserve also allows growth of the bounded skipped counter and reason string.
    assert additional+128<=s.RESERVE
    assert s.resident_bytes+additional<=s.options['memory_budget']


def test_full_coverage_fast_path_respects_shared_size_and_fixed_charges(data, monkeypatch):
    from certskip.optimized import pack, CompiledIndex
    q=R.of(x=I.eq(2),y=I.eq(7))
    cs,bs,*_=prepare([str(data)],work(q))
    complete=CompiledIndex(cs)
    fixed,temporary=1000,512
    ix,ids=pack(cs,bs,complete.memory_bytes+fixed+temporary,
                fixed_bytes=fixed,temporary_bytes=temporary)
    assert ix.memory_bytes+fixed+temporary<=complete.memory_bytes+fixed+temporary
    union=lambda chosen:{k:v for i in chosen for k,v in bs[i].items()}
    assert sum(union(ids).values())==sum(union(range(len(cs))).values())
    # Tight budgets still take the checked fallback, never install an over-budget index.
    small,small_ids=pack(cs,bs,512+fixed+temporary,fixed_bytes=fixed,temporary_bytes=temporary)
    assert small.memory_bytes+fixed+temporary<=512+fixed+temporary


def test_fast_path_does_not_keep_zero_benefit_certificates(data):
    from certskip.optimized import pack
    q=R.of(x=I.eq(2),y=I.eq(7))
    cs,bs,*_=prepare([str(data)],work(q))
    index,ids=pack(cs,[{} for _ in cs],100000)
    assert ids==[] and len(index)==0


def test_compact_cache_keys_preserve_types_and_file_identity():
    from certskip.optimized import _cache_key
    token=(1,2,3,4,5)
    assert _cache_key('/a',token,R.of(x=I.eq(True)))!=_cache_key('/a',token,R.of(x=I.eq(1)))
    assert _cache_key('/a',token,R.of(x=I.eq('1'))) != _cache_key('/a',token,R.of(x=I.eq(1)))
    assert _cache_key('/a',token,R.of(x=I.eq(1))) != _cache_key('/b',token,R.of(x=I.eq(1)))
    assert _cache_key('/a',token,R.of(x=I.eq(1))) != _cache_key('/a',(1,2,3,4,6),R.of(x=I.eq(1)))
    assert _cache_key('/a',token,R.of(x=I(1,3,False,True))) != _cache_key('/a',token,R.of(x=I(1,3)))


def test_compact_cache_retains_all_regions_at_small_budget(tmp_path):
    from certskip.experiments import generate_dataset
    from examples.selection_experiments import templates
    p=tmp_path/'small.parquet'
    generate_dataset(p,groups=100,group_size=100,seed=71)
    s=OptimizedCertSkip([p],memory_budget=32768,candidate_strategy='queries',triggers=False)
    w=work(*templates('high_overlap'))
    s.train(w);report=s.train(w)
    assert report.stats.pairs_verified==0 and report.stats.pairs_reused==1200
    assert s.resident_bytes+s.RESERVE+s.BUILD_TEMPORARY<=32768
    assert all(isinstance(key[2],bytes) for key in s._optimization.cache)


def test_copy_on_write_trial_matches_reconstruction_without_mutating_prefix(data):
    from certskip.optimized import CompiledIndex
    from certskip.engine import Certificate
    certificates=[]
    for file in ('one','two'):
        for group in range(6):
            for i in range(4):
                certificates.append(Certificate(file,(1,2,3,4,5),group,
                    R.of(x=I(i,i+3),y=I(10+i,20+i)),100+group))
    index=CompiledIndex();accepted=[]
    for i,c in enumerate(certificates):
        before=[r.encode() for r in index.certificates()];before_bytes=index.memory_bytes
        trial=index._with_certificate(c)
        reference=CompiledIndex(accepted+[c])
        assert [r.encode() for r in trial.certificates()]==[r.encode() for r in reference.certificates()]
        assert trial.memory_bytes==reference.memory_bytes
        assert index.memory_bytes==before_bytes and [r.encode() for r in index.certificates()]==before
        if i%3:
            index=trial;accepted.append(c)


def test_tight_compiled_packing_keeps_budget_and_useful_coverage(data):
    from certskip.optimized import pack
    queries=[R.of(x=I(i,i+1),y=I(i+3,i+4)) for i in range(15)]
    cs,bs,*_=prepare([str(data)],work(*queries))
    for budget in (2048,4096,8192):
        ix,ids=pack(cs,bs,budget,fixed_bytes=256,temporary_bytes=128)
        assert ix.memory_bytes+256+128<=budget
        assert len(ix)==len(ids)
        assert all(sum(bs[i].values())>0 for i in ids)
        for q in queries:
            assert _rows(execute([data],q,ix).table)==_rows(execute([data],q).table)


def test_tight_overlap_packing_keeps_only_positive_marginal_proofs(data):
    from certskip.optimized import pack
    queries=[R.of(x=I(i,i+1),y=I(i+3,i+4)) for i in range(15)]+[R.of(x=I(0,3),y=I(3,7))]*3
    cs,bs,*_=prepare([str(data)],work(*queries))
    for budget in (2048,4096,8192):
        ix,ids=pack(cs,bs,budget,fixed_bytes=256,temporary_bytes=128,policy='overlap')
        assert ix.memory_bytes+256+128<=budget
        covered=set()
        for i in ids:  # selection order: each accepted proof adds uncovered benefit
            new={k for k,v in bs[i].items() if v>0}-covered
            assert new, (budget,i)
            covered|=new
