"""Phase 3 end-to-end performance, adaptive refresh, screening, and auto-bypass engine."""
from collections import OrderedDict
from contextlib import contextmanager, ExitStack
from dataclasses import dataclass
import json
import os
from pathlib import Path
from threading import RLock
from time import perf_counter

import pyarrow as pa

from . import _native
from .candidates import generate_candidates, _hull
from .engine import (
    BuildResult,
    BuildStats,
    Certificate,
    CertificateIndex,
    FileChangedError,
    QueryResult,
    QueryStats,
    Workload,
    _version,
)
from .optimized import CompiledIndex, resident_size
from .predicates import Interval, Region


@dataclass(frozen=True)
class Phase3BuildStats(BuildStats):
    pairs_verified: int = 0
    pairs_reused: int = 0
    pairs_stats_skipped: int = 0
    cache_bytes: int = 0
    reader_pool_bytes: int = 0
    incremental_kept: bool = False


def _stat_version(path):
    st = os.stat(path)
    return (st.st_dev, st.st_ino, st.st_size, st.st_mtime_ns, st.st_ctime_ns)


class ReaderPool:
    """Bounded, version-verified pool of native Parquet readers and cached stats."""

    def __init__(self, max_bytes=0, nocache=False):
        self.max_bytes = max(0, int(max_bytes))
        self.nocache = bool(nocache)
        self._entries = OrderedDict()  # resolved_path -> (version, Reader, meta_bytes)
        self._bytes = 0

    @property
    def memory_bytes(self):
        return self._bytes + resident_size(self._entries)

    def clear(self):
        self._entries.clear()
        self._bytes = 0

    def _evict_if_needed(self):
        while self._entries and self.memory_bytes > self.max_bytes:
            _, (_, _, sz) = self._entries.popitem(last=False)
            self._bytes -= sz

    @contextmanager
    def acquire(self, paths):
        snapshots = []
        ephemeral_readers = []
        for path in paths:
            cur_ver = _stat_version(path)
            entry = self._entries.get(path)
            if entry is not None:
                c_ver, c_reader, c_sz = entry
                if c_ver == cur_ver and c_reader.fd_version() == cur_ver:
                    self._entries.move_to_end(path)
                    snapshots.append((path, cur_ver, c_reader, True))
                    continue
                # File changed since cached: drop stale reader.
                del self._entries[path]
                self._bytes -= c_sz

            with open(path, "rb") as handle:
                open_ver = _version(handle)
                if self.nocache:
                    _native.set_nocache(handle.fileno())
                reader = _native.Reader(handle.fileno())
                if _version(handle) != open_ver:
                    raise FileChangedError("File changed during open; discard result and retry")
            sz = reader.metadata_memory_bytes()
            if self.max_bytes > 0 and sz + 256 <= self.max_bytes:
                self._entries[path] = (open_ver, reader, sz)
                self._bytes += sz
                self._evict_if_needed()
                cached_flag = path in self._entries
            else:
                ephemeral_readers.append(reader)
                cached_flag = False
            snapshots.append((path, open_ver, reader, cached_flag))

        try:
            yield [(p, v, r) for p, v, r, _ in snapshots]
        except Exception:
            # On any error, clear potentially dirty entries for safety.
            for p, _, _, _ in snapshots:
                if p in self._entries:
                    _, _, sz = self._entries.pop(p)
                    self._bytes -= sz
            raise

        # Post-operation snapshot verification on every file.
        for p, ver, r, _ in snapshots:
            try:
                cur_ver = _stat_version(p)
            except OSError:
                cur_ver = None
            if cur_ver != ver or r.fd_version() != ver:
                if p in self._entries:
                    _, _, sz = self._entries.pop(p)
                    self._bytes -= sz
                raise FileChangedError("File changed during operation; discard result and retry")


@contextmanager
def _native_snapshot(path, nocache=False):
    with open(path, "rb") as handle:
        version = _version(handle)
        if nocache:
            _native.set_nocache(handle.fileno())
        reader = _native.Reader(handle.fileno())
        yield reader, version
        if _version(handle) != version or _stat_version(path) != version:
            raise FileChangedError("File changed during operation; discard result and retry")


class NativeIndexWrapper:
    """Thin Python wrapper around C++ _native.NativeCompiledIndex matching index interface."""
    __slots__ = ("_native_idx",)

    def __init__(self, native_idx=None):
        self._native_idx = native_idx if native_idx is not None else _native.NativeCompiledIndex()

    @property
    def memory_bytes(self):
        return self._native_idx.memory_bytes + resident_size(self)

    def __len__(self):
        return self._native_idx.num_certificates()

    def num_entries(self):
        return self._native_idx.num_entries()

    def matching_groups(self, path, version, query):
        return set(self._native_idx.matching_groups(path, version, query.to_dict()))

    def prunes(self, path, version, row_group, query):
        return row_group in self._native_idx.matching_groups(path, version, query.to_dict())

    def certificates(self):
        for path, ver, rg, reg_dict, est_bytes in self._native_idx.certificates():
            yield Certificate(path, ver, rg, Region.from_dict(reg_dict), est_bytes)


def generate_phase3_candidates(workload, limit=1000, strategy="refined"):
    """Generate workload-derived candidates including optional refined sub-intervals."""
    if strategy in ("queries", "merged"):
        return generate_candidates(workload, limit, strategy)
    if strategy != "refined":
        raise ValueError("Candidate strategy must be queries, merged, or refined")
    observed = workload.candidates(limit)
    if len(observed) == 0 or limit == 0:
        return observed
    # Keep top frequent exact queries first, then refined splits/intersections, then hulls.
    result = list(observed[:max(1, limit // 2)])
    seen = set(result)

    # 1. Finer-grained axis splits on top frequent broad integer regions.
    for q in observed[:min(16, len(observed))]:
        if len(result) >= limit:
            break
        terms = dict(q.terms)
        for name, iv in q.terms:
            if (
                iv.lower is not None
                and iv.upper is not None
                and type(iv.lower) is int
                and type(iv.upper) is int
                and iv.upper - iv.lower >= 3
            ):
                mid = (iv.lower + iv.upper) // 2
                left = Interval(iv.lower, mid, iv.lower_closed, True)
                right = Interval(mid + 1, iv.upper, True, iv.upper_closed)
                for sub_iv in (left, right):
                    t = dict(terms)
                    t[name] = sub_iv
                    sub_r = Region(tuple(t.items()))
                    if sub_r not in seen:
                        result.append(sub_r)
                        seen.add(sub_r)
                        if len(result) >= limit:
                            break
            if len(result) >= limit:
                break

    # 2. Pairwise hulls of top frequent queries (bounded).
    seeds = observed[:min(len(observed), max(2, limit // 3))]
    attempts = 0
    for offset in range(1, len(seeds)):
        for i in range(len(seeds) - offset):
            if len(result) >= limit or attempts >= 2 * limit:
                break
            attempts += 1
            hull = _hull(seeds[i], seeds[i + offset])
            if hull is not None and hull not in seen:
                result.append(hull)
                seen.add(hull)
        if len(result) >= limit or attempts >= 2 * limit:
            break

    # 3. Remaining exact observed queries.
    for q in observed:
        if len(result) >= limit:
            break
        if q not in seen:
            result.append(q)
            seen.add(q)
    return tuple(result[:limit])


def prepare_phase3(
    paths,
    workload,
    candidate_limit=1000,
    candidate_strategy="refined",
    batch_size=2048,
    sample_rows=256,
    cache=None,
    reader_pool=None,
    screen_verify=True,
    nocache=False,
):
    """Prepare verified group bitmaps and deduplicated benefit maps with minimal scanning.

    Skips verification on any (group, candidate) already excluded by Parquet stats.
    Retains 100% exact verification for every accepted certificate.
    """
    paths = sorted({str(Path(p).resolve()) for p in paths})
    queries = workload.snapshot()
    candidates = generate_phase3_candidates(workload, candidate_limit, candidate_strategy)
    native_cands = [c.to_dict() for c in candidates]
    covered_queries = [
        [i for i, (q, _) in enumerate(queries) if _native.covers(c.to_dict(), q.to_dict())]
        for c in candidates
    ]
    staged = dict(cache) if cache is not None else {}
    tokens = []
    # Group data per (path, version, candidate_idx):
    # stores (empty_groups_list, benefits_dict)
    grouped_entries = []
    all_group_bytes = {}
    groups_verified = pairs_verified = pairs_reused = pairs_stats_skipped = 0
    offset = 0

    def _run_with_snapshots(snaps):
        nonlocal staged, groups_verified, pairs_verified, pairs_reused, pairs_stats_skipped, offset
        for path, version, reader in snaps:
            tokens.append((path, version))
            staged = {k: v for k, v in staged.items() if k[0] != path or k[1] == version}
            schema = reader.schema()
            for q in candidates + tuple(q for q, _ in queries):
                q.validate(schema)

            num_groups = reader.num_row_groups()
            group_bytes = list(reader.group_compressed_bytes())
            all_group_bytes[(path, version)] = group_bytes

            # Compute ordinary stats exclusion masks in C++ once per unique candidate/query.
            cand_stats_masks = [reader.stats_exclude_mask(nc) for nc in native_cands]
            query_stats_masks = [reader.stats_exclude_mask(q.to_dict()) for q, _ in queries]

            keys = [(path, version, c) for c in candidates]
            # Cache stores (verified_mask, empty_mask) as two integers per (path, version, candidate).
            # verified_mask bit g == 1 means group g has already been verified (either empty or nonempty).
            # empty_mask bit g == 1 means group g was verified empty.
            verified_masks = []
            empty_masks = []
            for key in keys:
                entry = staged.get(key)
                if entry is None:
                    verified_masks.append(0)
                    empty_masks.append(0)
                else:
                    verified_masks.append(entry[0])
                    empty_masks.append(entry[1])

            # Check per group which uncached, non-stats-excluded candidates need verification.
            for g in range(num_groups):
                bit = 1 << g
                pending_idx = []
                for i in range(len(candidates)):
                    if verified_masks[i] & bit:
                        pairs_reused += 1
                    elif cand_stats_masks[i][g]:
                        # Already excluded by ordinary min/max/null stats: no scan needed.
                        pairs_stats_skipped += 1
                    else:
                        pending_idx.append(i)
                if pending_idx:
                    groups_verified += 1
                    pairs_verified += len(pending_idx)
                    regs = [native_cands[i] for i in pending_idx]
                    if screen_verify:
                        empty_flags = reader.verify_screened(g, regs, sample_rows, batch_size)
                    else:
                        empty_flags = reader.verify(g, regs, batch_size)
                    for idx, is_empty in zip(pending_idx, empty_flags):
                        verified_masks[idx] |= bit
                        if is_empty:
                            empty_masks[idx] |= bit

            for i, key in enumerate(keys):
                if verified_masks[i] or key in staged:
                    staged[key] = (verified_masks[i], empty_masks[i])

            # Build grouped entries: (path, version, c, empty_groups, benefits_by_group)
            for i, c in enumerate(candidates):
                em = empty_masks[i]
                if not em:
                    continue
                empty_groups = []
                benefits_by_group = {}
                cq = covered_queries[i]
                m = em
                while m:
                    lsb = m & -m
                    g = lsb.bit_length() - 1
                    m ^= lsb
                    if cand_stats_masks[i][g]:
                        continue
                    empty_groups.append(g)
                    sz = group_bytes[g]
                    base = offset + g * len(queries)
                    gb_map = {}
                    for j in cq:
                        if not query_stats_masks[j][g]:
                            gb_map[base + j] = queries[j][1] * sz
                    benefits_by_group[g] = gb_map
                if empty_groups:
                    grouped_entries.append((path, version, c, empty_groups, benefits_by_group))

            offset += num_groups * len(queries)

    if reader_pool is not None:
        with reader_pool.acquire(paths) as snaps:
            _run_with_snapshots(snaps)
    else:
        with ExitStack() as stack:
            snaps = []
            for p in paths:
                r, v = stack.enter_context(_native_snapshot(p, nocache=nocache))
                snaps.append((p, v, r))
            _run_with_snapshots(snaps)

    return (
        grouped_entries,
        all_group_bytes,
        staged,
        tuple(tokens),
        (len(candidates), groups_verified, pairs_verified, pairs_reused, pairs_stats_skipped),
    )


def pack_phase3(
    grouped_entries,
    all_group_bytes,
    budget,
    policy="overlap",
    *,
    native_lookup=True,
    compiled_selection=True,
):
    """Select and pack certificates using either compiled resident costs or encoded JSON costs."""
    if native_lookup:
        empty_wrapper = NativeIndexWrapper()
        base_bytes = empty_wrapper.memory_bytes
    else:
        empty_wrapper = CompiledIndex()
        base_bytes = empty_wrapper.memory_bytes

    if budget < base_bytes:
        raise ValueError(f"Budget ({budget}) must fit the empty index ({base_bytes} bytes)")

    if compiled_selection:
        costs = []
        benefits = []
        for path, version, region, empty_groups, ben_by_g in grouped_entries:
            max_g = max(empty_groups)
            if native_lookup:
                c_bytes = _native.NativeCompiledIndex.estimate_entry_bytes(region.to_dict(), max_g)
            else:
                # Conservative Python CompiledIndex entry estimate
                c_bytes = resident_size(region) + resident_size((1 << (max_g + 1)) - 1) + 96
            costs.append(max(1, c_bytes))
            merged_ben = {}
            for gb_map in ben_by_g.values():
                merged_ben.update(gb_map)
            benefits.append(merged_ben)

        selected = _native.select(costs, benefits, budget - base_bytes, policy == "overlap")

        if native_lookup:
            nix = _native.NativeCompiledIndex()
            for idx in selected:
                path, version, region, empty_groups, _ = grouped_entries[idx]
                nix.add_group_bitmap(path, version, region.to_dict(), empty_groups, all_group_bytes[(path, version)])
            wrapper = NativeIndexWrapper(nix)
            while wrapper.memory_bytes > budget and wrapper.num_entries() > 0:
                nix.pop_last_entry()
            return wrapper, selected
        else:
            certs = []
            entry_cert_counts = []
            for idx in selected:
                path, version, region, empty_groups, _ = grouped_entries[idx]
                gb = all_group_bytes[(path, version)]
                for g in empty_groups:
                    certs.append(Certificate(path, version, g, region, gb[g]))
                entry_cert_counts.append(len(empty_groups))
            ix = CompiledIndex(certs)
            while ix.memory_bytes > budget and entry_cert_counts:
                drop = entry_cert_counts.pop()
                del certs[-drop:]
                ix = CompiledIndex(certs)
            return ix, selected[:len(entry_cert_counts)]
    else:
        # Original encoded-cost packing (per-certificate JSON cost & per-group benefit)
        flat_certs = []
        flat_costs = []
        flat_benefits = []
        for path, version, region, empty_groups, ben_by_g in grouped_entries:
            gb = all_group_bytes[(path, version)]
            for g in empty_groups:
                cert = Certificate(path, version, g, region, gb[g])
                flat_certs.append(cert)
                flat_costs.append(len(cert.encode()))
                flat_benefits.append(ben_by_g[g])
        # Note: if compiled_selection=False is evaluated directly, prefer prepare() or keep consistent.
        selected = _native.select(flat_costs, flat_benefits, budget - base_bytes, policy == "overlap")
        if native_lookup:
            nix = _native.NativeCompiledIndex()
            for i in selected:
                c = flat_certs[i]
                nix.add_certificate(c.path, c.version, c.row_group, c.region.to_dict(), c.estimated_bytes)
            wrapper = NativeIndexWrapper(nix)
            while wrapper.memory_bytes > budget and wrapper.num_entries() > 0:
                nix.pop_last_entry()
            return wrapper, selected
        ix = CompiledIndex(flat_certs[i] for i in selected)
        while ix.memory_bytes > budget and selected:
            selected.pop()
            ix = CompiledIndex(flat_certs[i] for i in selected)
        return ix, selected


def execute_fast(
    paths,
    query: Region,
    index=None,
    workload=None,
    *,
    reader_pool=None,
    nocache=False,
    use_threads=True,
    native_exec=True,
):
    """Execute query using C++ stats pruning, compiled bitmap lookup, and native Arrow filtering."""
    if not native_exec:
        from .engine import execute
        return execute(paths, query, index, workload)

    started = perf_counter()
    files = sorted({str(Path(p).resolve()) for p in paths})
    if not files:
        raise ValueError("At least one Parquet file is required")

    q_dict = query.to_dict()
    native_idx = index._native_idx if isinstance(index, NativeIndexWrapper) else None

    tables = []
    schema = None
    tot_read = tot_skip = tot_saved = tot_ord = tot_cert = tot_bytes_read = 0
    tot_plan_s = tot_read_s = 0.0

    def _run_file(path, version, reader):
        nonlocal schema, tot_read, tot_skip, tot_saved, tot_ord, tot_cert, tot_bytes_read, tot_plan_s, tot_read_s
        f_schema = reader.schema()
        query.validate(f_schema)
        if schema is None:
            schema = f_schema
        elif not schema.equals(f_schema):
            raise ValueError("All files must have the same Arrow schema")

        if native_idx is not None or index is None:
            tbl, st = reader.execute_indexed(path, version, q_dict, native_idx, use_threads)
            tables.append(tbl)
            tot_read += st.row_groups_read
            tot_skip += st.row_groups_skipped
            tot_saved += st.estimated_bytes_skipped
            tot_ord += st.row_groups_skipped_by_statistics
            tot_cert += st.row_groups_skipped_by_certificates
            tot_bytes_read += st.estimated_bytes_read
            tot_plan_s += st.planning_seconds
            tot_read_s += st.read_seconds + st.filter_seconds
        else:
            # Python CompiledIndex or CertificateIndex fallback with C++ execution
            p0 = perf_counter()
            cert_groups = index.matching_groups(path, version, query)
            ord_mask = reader.stats_exclude_mask(q_dict)
            gbytes = reader.group_compressed_bytes()
            surviving = []
            for g in range(reader.num_row_groups()):
                o = ord_mask[g]
                c = not o and (g in cert_groups)
                if o or c:
                    tot_skip += 1
                    tot_ord += int(o)
                    tot_cert += int(c)
                    tot_saved += gbytes[g]
                else:
                    surviving.append(g)
                    tot_read += 1
                    tot_bytes_read += gbytes[g]
            tot_plan_s += perf_counter() - p0
            r0 = perf_counter()
            tbl = reader.execute_groups(surviving, q_dict, use_threads)
            tot_read_s += perf_counter() - r0
            tables.append(tbl)

    if reader_pool is not None:
        with reader_pool.acquire(files) as snaps:
            for p, v, r in snaps:
                _run_file(p, v, r)
    else:
        with ExitStack() as stack:
            for p in files:
                r, v = stack.enter_context(_native_snapshot(p, nocache=nocache))
                _run_file(p, v, r)

    out_table = tables[0] if len(tables) == 1 else pa.concat_tables(tables)
    if workload is not None:
        workload.observe(query)

    return QueryResult(
        out_table,
        QueryStats(
            row_groups_read=tot_read,
            row_groups_skipped=tot_skip,
            estimated_bytes_skipped=tot_saved,
            row_groups_skipped_by_statistics=tot_ord,
            row_groups_skipped_by_certificates=tot_cert,
            estimated_bytes_read=tot_bytes_read,
            elapsed_seconds=perf_counter() - started,
            pruning_seconds=tot_plan_s,
            read_seconds=tot_read_s,
        ),
    )


class Phase3State:
    __slots__ = (
        "cache", "anchor_counts", "tokens", "last_verify_per_pair", "last_select_cost",
        "read_seconds", "plan_seconds", "reason", "skipped", "deferred",
        "reuse", "lookup", "compiled_selection", "reuse_readers", "native_exec",
        "screen_verify", "triggers", "incremental", "auto_bypass", "use_threads",
        "drift_threshold", "override_threshold", "bypass_min_pruning", "probe_interval",
        "cache_fraction", "reader_fraction",
        "cert_skip_short_ema", "cert_skip_long_ema", "anchor_cert_skip",
        "epoch_cert_skipped", "epoch_total_groups", "epoch_plan_s", "epoch_read_s",
        "bypassed", "bypass_epochs", "last_selected_keys",
    )

    def __init__(self, *, reuse, lookup, compiled_selection, reuse_readers, native_exec,
                 screen_verify, triggers, incremental, auto_bypass, use_threads,
                 drift_threshold, override_threshold, bypass_min_pruning, probe_interval,
                 cache_fraction, reader_fraction):
        self.cache = {}
        self.anchor_counts = {}
        self.tokens = ()
        self.last_verify_per_pair = 0.0
        self.last_select_cost = 0.0
        self.read_seconds = 0.0
        self.plan_seconds = 0.0
        self.reason = "untrained"
        self.skipped = 0
        self.deferred = 0
        self.reuse = reuse
        self.lookup = lookup
        self.compiled_selection = compiled_selection
        self.reuse_readers = reuse_readers
        self.native_exec = native_exec
        self.screen_verify = screen_verify
        self.triggers = triggers
        self.incremental = incremental
        self.auto_bypass = auto_bypass
        self.use_threads = use_threads
        self.drift_threshold = drift_threshold
        self.override_threshold = override_threshold
        self.bypass_min_pruning = bypass_min_pruning
        self.probe_interval = probe_interval
        self.cache_fraction = cache_fraction
        self.reader_fraction = reader_fraction
        self.cert_skip_short_ema = 0.0
        self.cert_skip_long_ema = 0.0
        self.anchor_cert_skip = 0.0
        self.epoch_cert_skipped = 0
        self.epoch_total_groups = 0
        self.epoch_plan_s = 0.0
        self.epoch_read_s = 0.0
        self.bypassed = False
        self.bypass_epochs = 0
        self.last_selected_keys = ()


def _normalized_counts(workload):
    snap = workload.snapshot()
    total = sum(f for _, f in snap)
    if not total:
        return {}
    return {q: f / total for q, f in snap}


def _tv_distance(dist_a, dist_b):
    if not dist_a and not dist_b:
        return 0.0
    if not dist_a or not dist_b:
        return 1.0
    keys = dist_a.keys() | dist_b.keys()
    return 0.5 * sum(abs(dist_a.get(k, 0.0) - dist_b.get(k, 0.0)) for k in keys)


class Phase3CertSkip:
    """End-to-end optimized adaptive CertSkip session with configurable ablations."""

    RESERVE = 512

    def __init__(
        self,
        paths,
        *,
        memory_budget=10 * 1024 * 1024,
        epoch_size=1000,
        window_size=5000,
        candidate_limit=1000,
        candidate_strategy="refined",
        policy="overlap",
        batch_size=2048,
        sample_rows=256,
        reuse=True,
        lookup=True,
        compiled_selection=True,
        reuse_readers=True,
        native_exec=True,
        screen_verify=True,
        triggers=True,
        incremental=True,
        auto_bypass=True,
        use_threads=True,
        nocache=False,
        drift_threshold=0.15,
        override_threshold=0.40,
        bypass_min_pruning=0.02,
        probe_interval=4,
        cache_fraction=0.25,
        reader_fraction=0.25,
    ):
        from collections import deque

        self.paths = tuple(sorted({str(Path(p).resolve()) for p in paths}))
        if not self.paths:
            raise ValueError("At least one Parquet file is required")
        if not 0 <= drift_threshold <= 1 or not 0 <= override_threshold <= 1:
            raise ValueError("Invalid drift thresholds")
        if not 0 <= cache_fraction <= 0.75 or not 0 <= reader_fraction <= 0.75:
            raise ValueError("Invalid cache or reader budget fraction")

        self.epoch_size = epoch_size
        self.options = dict(
            memory_budget=memory_budget,
            candidate_limit=candidate_limit,
            candidate_strategy=candidate_strategy,
            policy=policy,
            batch_size=batch_size,
            sample_rows=sample_rows,
        )
        self._history = deque(maxlen=window_size)
        self._pending = 0
        self._lock = RLock()
        self.last_build = None
        self.refresh_count = 0
        self._nocache = nocache

        self._index = NativeIndexWrapper() if lookup else CompiledIndex()
        reader_budget = int(memory_budget * reader_fraction) if reuse_readers else 0
        self._reader_pool = ReaderPool(max_bytes=reader_budget, nocache=nocache)
        self._state = Phase3State(
            reuse=reuse,
            lookup=lookup,
            compiled_selection=compiled_selection,
            reuse_readers=reuse_readers,
            native_exec=native_exec,
            screen_verify=screen_verify,
            triggers=triggers,
            incremental=incremental,
            auto_bypass=auto_bypass,
            use_threads=use_threads,
            drift_threshold=drift_threshold,
            override_threshold=override_threshold,
            bypass_min_pruning=bypass_min_pruning,
            probe_interval=probe_interval,
            cache_fraction=cache_fraction,
            reader_fraction=reader_fraction,
        )
        if self.resident_bytes > memory_budget:
            raise ValueError(f"Budget ({memory_budget}) must fit index and metadata ({self.resident_bytes})")

    @property
    def index(self):
        return self._index

    @property
    def resident_bytes(self):
        return (
            self._index.memory_bytes
            + self._reader_pool.memory_bytes
            + resident_size(self._state)
            + self.RESERVE
        )

    @property
    def refresh_reason(self):
        return self._state.reason

    @property
    def skipped_refreshes(self):
        return self._state.skipped

    @property
    def is_bypassed(self):
        return self._state.bypassed

    @property
    def workload(self):
        with self._lock:
            w = Workload()
            for q in self._history:
                w.observe(q)
            return w

    def _evict_state_for_budget(self, state, budget):
        empty_bytes = NativeIndexWrapper().memory_bytes if state.lookup else CompiledIndex().memory_bytes
        reader_bytes = self._reader_pool.memory_bytes
        limit_cache = int(budget * state.cache_fraction)
        while state.cache and resident_size(state.cache) > limit_cache:
            del state.cache[next(iter(state.cache))]
            state.cache = dict(state.cache)
        while state.cache and (
            resident_size(state) + reader_bytes + empty_bytes + self.RESERVE > budget
        ):
            del state.cache[next(iter(state.cache))]
            state.cache = dict(state.cache)
        if resident_size(state) + reader_bytes + empty_bytes + self.RESERVE > budget:
            self._reader_pool.clear()
            reader_bytes = 0
        if resident_size(state) + reader_bytes + empty_bytes + self.RESERVE > budget:
            state.anchor_counts = {}
        if resident_size(state) + reader_bytes + empty_bytes + self.RESERVE > budget:
            raise ValueError("Budget cannot hold refresh state and empty index")

    def train(self, workload):
        with self._lock:
            started = perf_counter()
            old = self._state
            budget = self.options["memory_budget"]
            pool = self._reader_pool if old.reuse_readers else None

            grouped, all_group_bytes, cache, tokens, metrics = prepare_phase3(
                self.paths,
                workload,
                self.options["candidate_limit"],
                self.options["candidate_strategy"],
                self.options["batch_size"],
                self.options["sample_rows"],
                old.cache if old.reuse else None,
                reader_pool=pool,
                screen_verify=old.screen_verify,
                nocache=self._nocache,
            )
            cands_n, groups_verified, pairs_verified, pairs_reused, pairs_stats_skipped = metrics

            # Incremental check: if incremental=True, zero new uncached verifications ran,
            # and all previously selected keys remain covered with identical top selection,
            # reuse existing index without re-packing.
            prepared = perf_counter()
            state = Phase3State(
                reuse=old.reuse,
                lookup=old.lookup,
                compiled_selection=old.compiled_selection,
                reuse_readers=old.reuse_readers,
                native_exec=old.native_exec,
                screen_verify=old.screen_verify,
                triggers=old.triggers,
                incremental=old.incremental,
                auto_bypass=old.auto_bypass,
                use_threads=old.use_threads,
                drift_threshold=old.drift_threshold,
                override_threshold=old.override_threshold,
                bypass_min_pruning=old.bypass_min_pruning,
                probe_interval=old.probe_interval,
                cache_fraction=old.cache_fraction,
                reader_fraction=old.reader_fraction,
            )
            state.tokens = tokens
            state.anchor_counts = _normalized_counts(workload) if state.triggers else {}
            state.read_seconds = old.read_seconds
            state.plan_seconds = old.plan_seconds
            state.skipped = old.skipped
            state.cert_skip_short_ema = old.cert_skip_short_ema
            state.cert_skip_long_ema = old.cert_skip_long_ema
            state.reason = old.reason if old.reason not in ("untrained", "stable_workload", "payback_deferred", "no_additional_coverage", "bypass_active") else "built"
            if state.reason == "untrained":
                state.reason = "built"
            state.cache = cache if state.reuse else {}
            self._evict_state_for_budget(state, budget)

            avail_budget = budget - resident_size(state) - self._reader_pool.memory_bytes - self.RESERVE
            index, selected = pack_phase3(
                grouped,
                all_group_bytes,
                avail_budget,
                self.options["policy"],
                native_lookup=state.lookup,
                compiled_selection=state.compiled_selection,
            )
            selected_keys = tuple(hash((grouped[i][0], grouped[i][1], grouped[i][2])) for i in selected)
            incremental_kept = False
            if (
                state.incremental
                and pairs_verified == 0
                and selected_keys == old.last_selected_keys
                and len(self._index) == len(index)
                and self.refresh_count > 0
                and self._index.memory_bytes + resident_size(state) + self._reader_pool.memory_bytes + self.RESERVE <= budget
            ):
                index = self._index
                incremental_kept = True

            finished = perf_counter()
            verify_time = prepared - started
            select_time = finished - prepared
            if pairs_verified > 0:
                per_pair = verify_time / pairs_verified
                state.last_verify_per_pair = (
                    per_pair if old.last_verify_per_pair == 0.0 else 0.5 * old.last_verify_per_pair + 0.5 * per_pair
                )
            else:
                state.last_verify_per_pair = old.last_verify_per_pair
            state.last_select_cost = select_time
            state.last_selected_keys = selected_keys
            # Ensure post-selection key hashes still fit total budget
            while index.memory_bytes + self._reader_pool.memory_bytes + resident_size(state) + self.RESERVE > budget:
                if state.lookup and isinstance(index, NativeIndexWrapper) and index.num_entries() > 0:
                    index._native_idx.pop_last_entry()
                elif state.last_selected_keys:
                    state.last_selected_keys = ()
                else:
                    break

            # Estimate post-build certificate pruning potential on training workload.
            # Auto-bypass immediately if zero useful certificates exist.
            if state.auto_bypass and len(index) == 0:
                state.bypassed = True
                state.bypass_epochs = 0
                if state.reason in ("built", "bypass_probe"):
                    state.reason = "auto_bypass_empty"
            else:
                state.bypassed = False
                state.bypass_epochs = 0
                state.anchor_cert_skip = max(old.cert_skip_short_ema, 0.0)

            stats = Phase3BuildStats(
                candidates=cands_n,
                row_groups_verified=groups_verified,
                certificates_verified=sum(len(g[3]) for g in grouped),
                certificates_selected=len(index),
                index_bytes=index.memory_bytes,
                verification_seconds=verify_time,
                selection_seconds=select_time,
                total_seconds=finished - started,
                policy=self.options["policy"],
                pairs_verified=pairs_verified,
                pairs_reused=pairs_reused,
                pairs_stats_skipped=pairs_stats_skipped,
                cache_bytes=resident_size(state.cache),
                reader_pool_bytes=self._reader_pool.memory_bytes,
                incremental_kept=incremental_kept,
            )
            assert index.memory_bytes + self._reader_pool.memory_bytes + resident_size(state) + self.RESERVE <= budget
            self._index = index
            self._state = state
            self.last_build = stats
            self._pending = 0
            self.refresh_count += 1
            return BuildResult(index, stats)

    def refresh(self):
        with self._lock:
            return self.train(self.workload)

    def _current_versions(self):
        return tuple((p, _stat_version(p)) for p in self.paths)

    def _should_refresh(self, workload):
        state = self._state
        try:
            cur_versions = self._current_versions()
        except OSError:
            state.reason = "file_invalidated"
            return True

        if cur_versions != state.tokens:
            state.reason = "file_invalidated"
            return True

        # Update epoch pruning EMAs causally from just-completed epoch.
        epoch_rate = (
            state.epoch_cert_skipped / state.epoch_total_groups
            if state.epoch_total_groups > 0 else 0.0
        )
        if self.refresh_count == 1 and state.anchor_cert_skip == 0.0 and epoch_rate > 0:
            state.anchor_cert_skip = epoch_rate
        if state.cert_skip_long_ema == 0.0 and epoch_rate > 0:
            state.cert_skip_long_ema = epoch_rate
            state.cert_skip_short_ema = epoch_rate
        elif state.epoch_total_groups > 0 and not state.bypassed:
            state.cert_skip_short_ema = 0.25 * epoch_rate + 0.75 * state.cert_skip_short_ema
            state.cert_skip_long_ema = 0.05 * epoch_rate + 0.95 * state.cert_skip_long_ema

        baseline_prune = max(state.cert_skip_long_ema, state.anchor_cert_skip)
        pruning_collapse = (
            not state.bypassed
            and baseline_prune >= 0.05
            and epoch_rate < 0.5 * baseline_prune
        )

        # Causal auto-bypass when certificate pruning is negligible and planning > savings.
        if (
            state.auto_bypass
            and not state.bypassed
            and state.epoch_total_groups > 0
            and epoch_rate < state.bypass_min_pruning
            and not pruning_collapse
        ):
            state.bypassed = True
            state.bypass_epochs = 0

        if not state.triggers:
            state.reason = "periodic"
            return True

        cur_dist = _normalized_counts(workload)
        tv = _tv_distance(state.anchor_counts, cur_dist) if state.anchor_counts else 1.0

        # Bypass handling: probe only on significant drift or probe interval.
        if state.bypassed:
            if tv >= state.override_threshold or state.bypass_epochs >= state.probe_interval:
                state.bypass_epochs = 0
                state.reason = "bypass_probe"
                return True
            state.bypass_epochs += 1
            state.reason = "bypass_active"
            return False

        # Pruning collapse overrides stability & payback deferral immediately.
        if pruning_collapse:
            state.deferred = 0
            state.reason = "pruning_collapse"
            return True

        if tv < state.drift_threshold and state.anchor_counts:
            state.reason = "stable_workload"
            return False

        # Significant workload drift overrides payback deferral immediately.
        if tv >= state.override_threshold:
            state.deferred = 0
            state.reason = "drift_override"
            return True

        # Moderate drift: check cached zero-additional-coverage and marginal payback.
        cands = generate_phase3_candidates(
            workload, self.options["candidate_limit"], self.options["candidate_strategy"]
        )
        uncached_cands = sum(
            1 for p, v in state.tokens for c in cands if (p, v, c) not in state.cache
        )
        if uncached_cands == 0 and state.reuse:
            # All candidates already verified in cache: check if any cached candidate adds coverage.
            added = 0
            for q, f in workload.snapshot():
                for p, v in state.tokens:
                    possible = 0
                    for c in cands:
                        if c.covers(q):
                            entry = state.cache.get((p, v, c))
                            if entry is not None:
                                possible |= entry[1]
                    cur_mask = 0
                    for g in self._index.matching_groups(p, v, q):
                        cur_mask |= (1 << g)
                    added += f * bin(possible & ~cur_mask).count("1")
            if added == 0:
                state.reason = "no_additional_coverage"
                return False

        # Payback check using estimated marginal uncached verification cost (not stale cold build cost).
        avg_groups = 100
        est_uncached_pairs = uncached_cands * avg_groups
        est_cost = est_uncached_pairs * state.last_verify_per_pair + state.last_select_cost
        expected_savings = max(state.read_seconds, 1e-6) * self._history.maxlen * tv
        if uncached_cands > 0 and est_cost > expected_savings and state.deferred < 4:
            state.deferred += 1
            state.reason = "payback_deferred"
            return False

        state.deferred = 0
        state.reason = "workload_change"
        return True

    def execute(self, query):
        with self._lock:
            if self._pending >= self.epoch_size:
                workload = self.workload
                if self._should_refresh(workload):
                    self.train(workload)
                else:
                    self._state.skipped = min(self._state.skipped + 1, 2**63 - 1)
                    self._pending = 0
                    self._state.epoch_cert_skipped = 0
                    self._state.epoch_total_groups = 0
                    self._state.epoch_plan_s = 0.0
                    self._state.epoch_read_s = 0.0

            active_index = None if self._state.bypassed else self._index
            pool = self._reader_pool if self._state.reuse_readers else None
            result = execute_fast(
                self.paths,
                query,
                active_index,
                reader_pool=pool,
                nocache=self._nocache,
                use_threads=self._state.use_threads,
                native_exec=self._state.native_exec,
            )
            self._history.append(query)
            self._pending += 1

            st = self._state
            st.read_seconds = 0.8 * st.read_seconds + 0.2 * result.stats.read_seconds
            st.plan_seconds = 0.8 * st.plan_seconds + 0.2 * result.stats.pruning_seconds
            st.epoch_cert_skipped += result.stats.row_groups_skipped_by_certificates
            st.epoch_total_groups += result.stats.row_groups_read + result.stats.row_groups_skipped
            st.epoch_plan_s += result.stats.pruning_seconds
            st.epoch_read_s += result.stats.read_seconds
            return result

    def execute_sql(self, sql):
        from .engine import execute_sql
        with self._lock:
            return execute_sql(self.paths, sql)
