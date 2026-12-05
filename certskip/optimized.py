"""Opt-in optimizations retaining the original engine as a reproducible baseline.

Resident budget includes the compiled index, proof cache and refresh decision state.
The existing bounded workload window and transient build/query buffers remain outside
that budget. Cache entries are populated only by successful immutable-file snapshots.
"""
from collections import Counter
from dataclasses import dataclass
import json
import os
import sys
from time import perf_counter

import duckdb

from . import _native
from .candidates import generate_candidates
from .engine import (Certificate, CertificateIndex, BuildResult, BuildStats, Workload,
                     _snapshot, _compressed_bytes, _stats_exclude, execute)
from .session import CertSkip


def resident_size(value, seen=None):
    """Recursive CPython-owned storage, including container capacity and slot objects.

    Shared objects count once within a structure. Class objects/code are shared by
    all sessions and excluded. No native allocations are owned by these structures.
    """
    if seen is None:
        seen = set()
    if id(value) in seen:
        return 0
    seen.add(id(value))
    size = sys.getsizeof(value)
    if isinstance(value, dict):
        size += sum(resident_size(k, seen)+resident_size(v, seen) for k,v in value.items())
    elif isinstance(value, (tuple, list, set, frozenset)):
        size += sum(resident_size(v, seen) for v in value)
    else:
        if hasattr(value, '__dict__'):
            size += resident_size(value.__dict__, seen)
        for cls in type(value).__mro__:
            for slot in getattr(cls, '__slots__', ()):
                if slot not in ('__dict__', '__weakref__') and hasattr(value, slot):
                    size += resident_size(getattr(value, slot), seen)
    return size


def bit_groups(mask):
    while mask:
        bit = mask & -mask
        yield bit.bit_length()-1
        mask ^= bit


class CompiledIndex:
    """One predicate per distinct region, grouped by file token and column signature.

    A bitmap identifies certified groups. No serialized payload or lazy decode cache
    is retained. Memory reports include every owned dictionary, predicate and bitmap.
    """
    __slots__ = ('_files',)

    def __init__(self, certificates=()):
        self._files = {}
        for c in certificates:
            sizes, buckets = self._files.setdefault((c.path, c.version), ({}, {}))
            sizes[c.row_group] = c.estimated_bytes
            signature = tuple(name for name, _ in c.region.terms)
            regions = buckets.setdefault(signature, {})
            regions[c.region] = regions.get(c.region, 0) | (1 << c.row_group)

    @property
    def memory_bytes(self):
        return resident_size(self)

    def __len__(self):
        return sum(bin(mask).count('1') for _, buckets in self._files.values()
                   for regions in buckets.values() for mask in regions.values())

    def matching_groups(self, path, version, query):
        entry = self._files.get((path, version))
        if entry is None:
            return set()  # Includes empty indexes and stale files: no predicate work.
        query_terms = dict(query.terms)
        mask = 0
        for signature, regions in entry[1].items():
            if not all(name in query_terms for name in signature):
                continue
            for region, groups in regions.items():
                if all(bound.contains(query_terms[name]) for name, bound in region.terms):
                    mask |= groups
        return set(bit_groups(mask))

    def prunes(self, path, version, row_group, query):
        return row_group in self.matching_groups(path, version, query)

    def add_certificate(self, certificate):
        """Add one certificate to the compiled representation incrementally."""
        sizes, buckets = self._files.setdefault((certificate.path, certificate.version), ({}, {}))
        sizes[certificate.row_group] = certificate.estimated_bytes
        signature = tuple(name for name, _ in certificate.region.terms)
        regions = buckets.setdefault(signature, {})
        regions[certificate.region] = regions.get(certificate.region, 0) | (1 << certificate.row_group)

    def _with_certificate(self, certificate):
        """Private copy-on-write trial: unchanged groups/regions are not rebuilt."""
        trial = CompiledIndex()
        trial._files = self._files.copy()
        key = (certificate.path, certificate.version)
        old_sizes, old_buckets = self._files.get(key, ({}, {}))
        sizes, buckets = old_sizes.copy(), old_buckets.copy()
        signature = tuple(name for name, _ in certificate.region.terms)
        regions = old_buckets.get(signature, {}).copy()
        sizes[certificate.row_group] = certificate.estimated_bytes
        regions[certificate.region] = regions.get(certificate.region, 0) | (1 << certificate.row_group)
        buckets[signature] = regions
        trial._files[key] = (sizes, buckets)
        return trial

    def certificates(self):
        for (path, version), (sizes, buckets) in self._files.items():
            for regions in buckets.values():
                for region, mask in regions.items():
                    for group in bit_groups(mask):
                        yield Certificate(path, version, group, region, sizes[group])


@dataclass(frozen=True)
class OptimizedBuildStats(BuildStats):
    pairs_verified: int = 0
    pairs_reused: int = 0
    cache_bytes: int = 0


def _cache_key(path, version, region):
    """Canonical, type-preserving bytes avoid retaining a second Region object graph.

    Full encodings (not hashes) avoid collisions. File identity remains part of the
    key; no persisted cache or unverified external record is accepted.
    """
    return (path, version, json.dumps(region.to_dict(), sort_keys=True,
                                     separators=(',', ':')).encode())


def prepare(paths, workload, candidate_limit=1000, candidate_strategy='queries',
            batch_size=65536, cache=None):
    """Recompute benefits without scans for cached (file version, region) outcomes.

    Cache both empty and nonempty outcomes for every group, as one integer bitmap
    per region/file. Stage changes locally, so failed snapshot checks publish none.
    Hoist containment and statistics checks out of the candidate/group cross product.
    """
    queries = workload.snapshot()
    candidates = generate_candidates(workload, candidate_limit, candidate_strategy)
    native = [q.to_dict() for q in candidates]
    covered_queries = [[i for i,(q,_) in enumerate(queries)
                        if _native.covers(c.to_dict(), q.to_dict())] for c in candidates]
    staged = dict(cache) if cache is not None else {}
    certificates, benefits, tokens = [], [], []
    groups_verified = pairs_verified = pairs_reused = 0
    offset = 0
    for path in paths:
        with _snapshot(path) as (parquet, version, reader):
            tokens.append((path, version))
            staged = {key: bits for key,bits in staged.items() if key[0] != path or key[1] == version}
            for q in candidates + tuple(q for q,_ in queries):
                q.validate(parquet.schema_arrow)
            keys = [_cache_key(path, version, c) for c in candidates]
            missing = [i for i,key in enumerate(keys) if key not in staged]
            masks = [staged.get(key, 0) for key in keys]
            pairs_reused += (len(candidates)-len(missing))*parquet.num_row_groups
            for g in range(parquet.num_row_groups):
                metadata = parquet.metadata.row_group(g)
                size = _compressed_bytes(metadata)
                if missing:
                    empty = reader.verify(g, [native[i] for i in missing], batch_size)
                    groups_verified += 1
                    pairs_verified += len(missing)
                    for i, valid in zip(missing, empty):
                        if valid:
                            masks[i] |= 1 << g
                ordinary = [_stats_exclude(metadata, q) for q,_ in queries]
                for i,c in enumerate(candidates):
                    if masks[i] & (1 << g):
                        certificates.append(Certificate(path, version, g, c, size))
                        benefits.append({offset+g*len(queries)+j: queries[j][1]*size
                                         for j in covered_queries[i] if not ordinary[j]})
            for i in missing:
                staged[keys[i]] = masks[i]
            offset += parquet.num_row_groups*len(queries)
    return certificates, benefits, staged, tuple(tokens), (len(candidates), groups_verified, pairs_verified, pairs_reused)


def compiled_certificate_costs(certificates):
    """Pooled incremental resident cost for certificates sharing a region key."""
    partial = CompiledIndex()
    costs_by_key = {}
    costs = [1] * len(certificates)
    for i, certificate in enumerate(certificates):
        key = (certificate.path, certificate.version,
               tuple(name for name, _ in certificate.region.terms), certificate.region)
        if key in costs_by_key:
            costs[i] = costs_by_key[key]
            partial.add_certificate(certificate)
            continue
        before = partial.memory_bytes
        partial.add_certificate(certificate)
        after = partial.memory_bytes
        pooled_cost = max(1, after-before)
        costs_by_key[key] = pooled_cost
        costs[i] = pooled_cost
    return costs


def pack(certificates, benefits, budget, policy='overlap', compiled=True,
         fixed_bytes=0, temporary_bytes=0):
    """Select proofs against resident compiled costs and one stated memory budget.

    The selector remains the existing greedy/nonadditive overlap policy. Cost inputs
    describe the actual CompiledIndex representation rather than encoded JSON. The
    caller may also charge persistent metadata and transient build structures.
    """
    empty = CompiledIndex() if compiled else CertificateIndex()
    fixed_bytes = max(0, int(fixed_bytes))
    temporary_bytes = max(0, int(temporary_bytes))
    available = budget-fixed_bytes-temporary_bytes
    if available < empty.memory_bytes:
        raise ValueError('Budget cannot hold the empty index and accounted state')
    if compiled:
        costs = compiled_certificate_costs(certificates)
    else:
        records = [c.encode() for c in certificates]
        costs = [len(r) for r in records]
    if compiled:
        # If all positive coverage fits in the actual shared representation, there
        # is no budget tradeoff left to search. Unconstrained native greedy reaches
        # the union of every positive benefit and excludes zero-marginal proofs.
        # Charge the complete representation before accepting this fast path.
        complete_ids = _native.select(costs, benefits, sum(costs), policy == 'overlap')
        complete = CompiledIndex(certificates[i] for i in complete_ids)
        if complete.memory_bytes <= available:
            return complete, complete_ids
    ids = _native.select(costs, benefits, available-empty.memory_bytes,
                         policy == 'overlap')
    if compiled:
        index = CompiledIndex(certificates[i] for i in ids)
        if index.memory_bytes <= available:
            selected = set(ids)
            covered = {key for i in ids for key, value in benefits[i].items() if value > 0}
            remaining = sorted((i for i in range(len(certificates)) if i not in selected),
                               key=lambda i: sum(benefits[i].values()), reverse=True)
            for i in remaining:
                if not any(value > 0 and (policy != 'overlap' or key not in covered)
                           for key, value in benefits[i].items()):
                    continue
                trial = index._with_certificate(certificates[i])
                if trial.memory_bytes <= available:
                    index = trial
                    ids.append(i)
                    covered.update(key for key, value in benefits[i].items() if value > 0)
            return index, ids
        # The initial approximate cost model can undercharge shared metadata.
        # Trim to the exact bound below; adding more proofs cannot repair that.
    while True:
        if compiled:
            index = CompiledIndex(certificates[i] for i in ids)
        else:
            index = CertificateIndex()
            index._payload = b''.join(records[i] for i in ids)
        persistent = fixed_bytes+temporary_bytes+index.memory_bytes
        if persistent <= budget:
            return index, ids
        if not ids:
            return index, ids
        ids.pop()


class RefreshState:
    __slots__ = ('cache', 'anchor', 'tokens', 'last_cost', 'read_seconds', 'reason',
                 'skipped', 'deferred', 'reuse', 'lookup', 'triggers', 'threshold', 'cache_fraction')

    def __init__(self, reuse, lookup, triggers, threshold, cache_fraction):
        self.cache = {}
        self.anchor = b''
        self.tokens = ()
        self.last_cost = self.read_seconds = 0.0
        self.reason = 'untrained'
        self.skipped = self.deferred = 0
        self.reuse, self.lookup, self.triggers = reuse, lookup, triggers
        self.threshold, self.cache_fraction = threshold, cache_fraction


def signature(workload):
    return json.dumps([(q.to_dict(), f) for q,f in workload.snapshot()],
                      sort_keys=True, separators=(',', ':')).encode()


def counts(encoded):
    return {json.dumps(q, sort_keys=True): f for q,f in json.loads(encoded)} if encoded else {}


def versions(paths):
    result = []
    for path in paths:
        st = os.stat(path)
        result.append((path, (st.st_dev, st.st_ino, st.st_size, st.st_mtime_ns, st.st_ctime_ns)))
    return tuple(result)


class OptimizedCertSkip(CertSkip):
    """Incremental session. Flags permit independently measured ablations.

    All additional resident proof/decision state is charged. Conservative accounting
    counts shared objects between index/state twice and charges scalar and build
    reserves. Candidate/coverage buffers, old/new build staging, Arrow/DuckDB buffers,
    and existing history/paths/options remain outside this budget. The fixed build
    reserve is not a bound on all transient allocation or process RSS. No persistent
    cache is trusted across processes.
    """
    __slots__ = ('_optimization',)
    RESERVE = 512
    BUILD_TEMPORARY = 512

    def __init__(self, paths, *, reuse=True, lookup=True, triggers=False,
                 change_threshold=.2, cache_fraction=.25, **kwargs):
        if not 0 <= change_threshold <= 1 or not 0 <= cache_fraction <= .75:
            raise ValueError('Invalid change threshold or cache fraction')
        super().__init__(paths, **kwargs)
        self._optimization = RefreshState(reuse, lookup, triggers, change_threshold, cache_fraction)
        if lookup:
            self._index = CompiledIndex()
        if self.resident_bytes + self.RESERVE > self.options['memory_budget']:
            raise ValueError('Budget must fit index and refresh metadata')

    @property
    def resident_bytes(self):
        return self._index.memory_bytes + resident_size(self._optimization) + 8

    @property
    def refresh_reason(self):
        return self._optimization.reason

    @property
    def skipped_refreshes(self):
        return self._optimization.skipped

    def train(self, workload):
        with self._lock:
            self._check_open()
            started = perf_counter()
            old = self._optimization
            cs, bs, cache, tokens, metrics = prepare(self.paths, workload,
                self.options['candidate_limit'], self.options['candidate_strategy'],
                self.options['batch_size'], old.cache if old.reuse else None)
            state = RefreshState(old.reuse, old.lookup, old.triggers, old.threshold, old.cache_fraction)
            state.tokens = tokens if state.triggers else ()
            state.anchor = signature(workload) if state.triggers else b''
            state.read_seconds = old.read_seconds
            state.skipped = old.skipped
            state.reason = 'built'
            budget = self.options['memory_budget']
            # Do not retain an unbounded history of proofs. Eviction only causes rescans.
            state.cache = cache if state.reuse else {}
            while state.cache and resident_size(state.cache) > budget*state.cache_fraction:
                del state.cache[next(iter(state.cache))]
                state.cache = dict(state.cache)  # Release retained dictionary capacity.
            empty_bytes = (CompiledIndex() if state.lookup else CertificateIndex()).memory_bytes
            if resident_size(state)+empty_bytes+self.RESERVE+8 > budget:
                state.anchor = b''  # Safe fallback: disable stable-workload shortcut.
            while state.cache and resident_size(state)+empty_bytes+self.RESERVE+8 > budget:
                del state.cache[next(iter(state.cache))]
                state.cache = dict(state.cache)  # Release retained dictionary capacity.
            if resident_size(state)+empty_bytes+self.RESERVE+8 > budget:
                raise ValueError('Budget cannot hold file tokens and refresh state')
            prepared = perf_counter()
            index, ids = pack(cs, bs, budget,
                             self.options['policy'], state.lookup,
                             fixed_bytes=resident_size(state)+self.RESERVE+8+self.BUILD_TEMPORARY,
                             temporary_bytes=0)
            finished = perf_counter()
            state.last_cost = finished-started
            stats = OptimizedBuildStats(metrics[0], metrics[1], len(cs), len(index), index.memory_bytes,
                prepared-started, finished-prepared, finished-started, self.options['policy'],
                metrics[2], metrics[3], resident_size(state.cache))
            assert index.memory_bytes + resident_size(state)+8 <= budget
            # Snapshot verification, packing, and budget validation all succeeded.
            self._index, self._optimization = index, state
            self.last_build = stats
            self._pending = 0
            self.refresh_count += 1
            return BuildResult(index, stats)

    def _should_refresh(self, workload):
        state = self._optimization
        if not state.triggers or versions(self.paths) != state.tokens or not state.anchor:
            state.reason = 'periodic_or_invalidated'
            return True
        current = signature(workload)
        a, b = counts(state.anchor), counts(current)
        total_a, total_b = sum(a.values()), sum(b.values())
        distance = .5*sum(abs(a.get(k,0)/max(1,total_a)-b.get(k,0)/max(1,total_b)) for k in a.keys() | b.keys())
        if distance < state.threshold or a == b:
            state.reason = 'stable_workload'
            return False
        # All current candidates already classified: compute a free upper bound on
        # additional covered events from the reusable proofs, without data reads.
        candidates = generate_candidates(workload, self.options['candidate_limit'], self.options['candidate_strategy'])
        keys = {(path, version, c): _cache_key(path, version, c)
                for path,version in state.tokens for c in candidates}
        complete = all(key in state.cache for key in keys.values())
        if complete:
            added = 0
            for q,f in workload.snapshot():
                for path, version in state.tokens:
                    possible = 0
                    for c in candidates:
                        if c.covers(q):
                            possible |= state.cache[keys[path,version,c]]
                    current_mask = sum(1 << g for g in self._index.matching_groups(path,version,q))
                    added += f*bin(possible & ~current_mask).count('1')
            if not added:
                state.reason = 'no_additional_coverage'
                return False
        # A bounded payback gate, using only past observed read costs. Four deferred
        # epochs trigger a probe, so erroneous cost estimates cannot starve adaptation.
        expected_savings = state.read_seconds * self._history.maxlen * distance
        if not complete and state.last_cost > expected_savings and state.deferred < 4:
            state.deferred += 1
            state.reason = 'payback_deferred'
            return False
        state.reason = 'workload_change'
        return True

    def execute(self, query):
        with self._lock:
            self._check_open()
            if self._pending >= self.epoch_size:
                workload = self.workload
                if self._should_refresh(workload):
                    self.train(workload)
                else:
                    self._optimization.skipped = min(self._optimization.skipped + 1, 2**63-1)
                    self._pending = 0
            # Same optional session-owned connection as CertSkip; default stays fresh.
            if self._reuse_connection and self._connection is None:
                self._connection = duckdb.connect()
            if self._connection is None:
                result = execute(self.paths, query, self._index)
            else:
                result = execute(self.paths, query, self._index, connection=self._connection)
            self._history.append(query)
            self._pending += 1
            state = self._optimization
            state.read_seconds = .8*state.read_seconds + .2*result.stats.read_seconds
            # Only bounded scalars change here; their maximum growth fits RESERVE.
            return result
