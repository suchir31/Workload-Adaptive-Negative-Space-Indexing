"""Workload-independent competing indexes over one immutable Parquet file.

GridIndex   per-row-group occupancy bitsets over a fixed multidimensional grid.
BloomIndex  per-row-group Bloom filters over composite value tuples.
independent_certificate_workload  candidate regions for absence certificates that are
            derived only from the file's column domains (no query predicates).

Both indexes are *conservative*: they answer "may contain" (read the row group) unless
they can prove no row of the group can satisfy the query. Columns a structure does not
cover, unsupported predicates and non-integer values fall back to reading (min/max
statistics are applied separately by the caller, exactly as for CertSkip).

Memory is charged as the bytes of every resident array (bitsets, boundaries, per-group
offsets/sizes) plus a fixed 64-byte header per structure and 16 bytes per dimension.
Temporary construction buffers are excluded and reported separately as build time.
"""
from dataclasses import dataclass
import math
from time import perf_counter

import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq

from certskip import Interval as I, Region as R, Workload

HEADER = 64
PER_DIM = 16
_INT_KINDS = 'iu'


def load_columns(path, columns):
    """Columns as (values int64/float64, valid bool) numpy pairs, plus row-group offsets."""
    pf = pq.ParquetFile(path)
    table = pf.read(columns=list(columns))
    out = {}
    for c in columns:
        arr = table.column(c).combine_chunks()
        valid = ~np.asarray(arr.is_null().to_numpy(zero_copy_only=False), dtype=bool)
        is_int = pa.types.is_integer(arr.type)
        vals = np.asarray(arr.fill_null(0).to_numpy(zero_copy_only=False))
        vals = vals.astype(np.int64 if is_int else np.float64)
        out[c] = (vals, valid, is_int)
    sizes = [pf.metadata.row_group(g).num_rows for g in range(pf.num_row_groups)]
    offsets = np.concatenate([[0], np.cumsum(sizes)]).astype(np.int64)
    return out, offsets


def interval_mask(vals, valid, iv):
    """Exact SQL semantics of one Interval term (NULL never matches)."""
    m = valid.copy()
    if iv.lower is not None:
        m &= (vals >= iv.lower) if iv.lower_closed else (vals > iv.lower)
    if iv.upper is not None:
        m &= (vals <= iv.upper) if iv.upper_closed else (vals < iv.upper)
    return m


def matching_groups(cols, offsets, query):
    """Ground truth: row groups containing at least one row that satisfies `query`."""
    n = offsets[-1]
    m = np.ones(n, dtype=bool)
    for name, iv in query.terms:
        vals, valid, _ = cols[name]
        m &= interval_mask(vals, valid, iv)
    hits = np.flatnonzero(m)
    return set(np.unique(np.searchsorted(offsets, hits, side='right') - 1).tolist())


def file_version(path):
    """The same (inode, size, mtime) token CertSkip uses for certificates."""
    from certskip.phase3 import _stat_version
    return _stat_version(str(path))


def stale(index, version):
    return version is not None and index.version is not None and version != index.version


# ----------------------------------------------------------------------------- grid

@dataclass
class GridIndex:
    dims: tuple
    kind: str                 # 'equiwidth' or 'quantile'
    inner_edges: list         # per dimension: sorted interior boundaries (len = cells-1)
    shape: tuple              # cells per dimension, +1 trailing NULL cell each
    bits: np.ndarray          # (groups, ceil(prod(shape)/8)) packed occupancy
    build_seconds: float = 0.0
    version: tuple = None     # file token the index was built from (see stale())

    @property
    def memory_bytes(self):
        return int(self.bits.nbytes + sum(8 * len(e) for e in self.inner_edges)
                   + HEADER + PER_DIM * len(self.dims))

    @staticmethod
    def edges_for(vals, valid, cells, kind, is_int):
        v = vals[valid]
        if v.size == 0 or cells <= 1:
            return np.empty(0)
        lo, hi = float(v.min()), float(v.max())
        if kind == 'equiwidth':
            if is_int:
                # Integer-aligned cells: boundaries at ceilings so every cell holds whole values.
                edges = np.unique(np.ceil(np.linspace(lo, hi + 1, cells + 1)[1:-1]))
            else:
                edges = np.linspace(lo, hi, cells + 1)[1:-1]
        else:
            sample = v if v.size <= 200_000 else v[np.linspace(0, v.size - 1, 200_000).astype(np.int64)]
            edges = np.unique(np.quantile(sample, np.linspace(0, 1, cells + 1)[1:-1], method='higher'))
        return edges[(edges > lo) & (edges <= hi)].astype(np.float64)

    @classmethod
    def memory_for(cls, groups, cells, ndims):
        total = (cells + 1) ** ndims
        return groups * math.ceil(total / 8) + ndims * 8 * (cells - 1) + HEADER + PER_DIM * ndims

    @classmethod
    def build(cls, cols, offsets, dims, cells, kind='equiwidth'):
        start = perf_counter()
        edges, ids = [], []
        n = offsets[-1]
        flat = np.zeros(n, dtype=np.int64)
        shape = []
        for d in dims:
            vals, valid, is_int = cols[d]
            e = cls.edges_for(vals, valid, cells, kind, is_int)
            k = len(e) + 1                      # value cells; index k is the NULL cell
            cell = np.searchsorted(e, vals, side='right')
            cell[~valid] = k
            flat = flat * (k + 1) + cell
            edges.append(e)
            shape.append(k + 1)
        total = int(np.prod(shape))
        groups = len(offsets) - 1
        occ = np.zeros((groups, total), dtype=bool)
        gid = np.searchsorted(offsets, np.arange(n), side='right') - 1
        occ[gid, flat] = True
        bits = np.packbits(occ, axis=1)
        return cls(tuple(dims), kind, edges, tuple(shape), bits, perf_counter() - start)

    def supports(self, query):
        names = {n for n, _ in query.terms}
        return any(d in names for d in self.dims)

    def may_contain(self, query, version=None):
        """Boolean array over row groups: False only if every intersecting cell is empty.

        If `version` (the current file token) differs from the build token, nothing is
        pruned: a stale index must never skip data of a changed file.
        """
        groups = self.bits.shape[0]
        if stale(self, version):
            return np.ones(groups, dtype=bool)
        terms = dict(query.terms)
        slices = []
        for d, e, k1 in zip(self.dims, self.inner_edges, self.shape):
            k = k1 - 1
            iv = terms.get(d)
            if iv is None:
                slices.append(slice(0, k1))     # unconstrained: every cell incl. NULL
                continue
            lo = 0 if iv.lower is None else int(np.searchsorted(e, iv.lower, side='right'))
            hi = k - 1 if iv.upper is None else int(np.searchsorted(e, iv.upper, side='right'))
            if iv.lower is not None and iv.upper is not None and (
                    iv.lower > iv.upper or (iv.lower == iv.upper and not (iv.lower_closed and iv.upper_closed))):
                return np.zeros(groups, dtype=bool)  # empty predicate interval
            slices.append(slice(lo, hi + 1))     # NULL cell excluded: NULL never matches
        if any(s.start >= s.stop for s in slices):
            return np.zeros(groups, dtype=bool)
        occ = np.unpackbits(self.bits, axis=1, count=int(np.prod(self.shape))).reshape((groups,) + self.shape)
        sub = occ[(slice(None),) + tuple(slices)]
        return sub.reshape(groups, -1).any(axis=1)


def tune_grid(cols, offsets, dims, budget, training, kinds=('equiwidth', 'quantile'),
              resolutions=(2, 4, 8, 16, 32, 64, 128, 256, 512)):
    """Pick (kind, resolution) using only the training workload and the data.

    Feasible = memory within budget. Choose the highest mean training pruning; ties go to
    the smaller structure. Returns (best GridIndex or None, tuning seconds, trials).
    """
    start = perf_counter()
    groups = len(offsets) - 1
    best, trials = None, []
    queries = [q for q, _ in training.snapshot()]
    weights = [f for _, f in training.snapshot()]
    for kind in kinds:
        for r in resolutions:
            if GridIndex.memory_for(groups, r, len(dims)) > budget:
                continue
            g = GridIndex.build(cols, offsets, dims, r, kind)
            if g.memory_bytes > budget:
                continue
            pruned = sum(w * (groups - int(g.may_contain(q).sum())) for q, w in zip(queries, weights))
            score = pruned / (sum(weights) * groups) if queries else 0.0
            trials.append(dict(kind=kind, cells=r, bytes=g.memory_bytes, training_pruning=score))
            if best is None or score > best[0] + 1e-12 or (abs(score - best[0]) <= 1e-12 and g.memory_bytes < best[1].memory_bytes):
                best = (score, g)
    return (best[1] if best else None), perf_counter() - start, trials


# ---------------------------------------------------------------------------- bloom

_M64 = np.uint64(0xFFFFFFFFFFFFFFFF)


def _mix(x):
    """splitmix64 finalizer, vectorized over uint64 (wrapping arithmetic)."""
    with np.errstate(over='ignore'):
        x = (x ^ (x >> np.uint64(30))) * np.uint64(0xBF58476D1CE4E5B9)
        x = (x ^ (x >> np.uint64(27))) * np.uint64(0x94D049BB133111EB)
        return x ^ (x >> np.uint64(31))


def composite_hash(columns, seed):
    h = np.full(len(columns[0]), np.uint64(seed), dtype=np.uint64)
    with np.errstate(over='ignore'):
        for c in columns:
            h = _mix(h ^ np.asarray(c, dtype=np.int64).view(np.uint64))
    return h


@dataclass
class BloomIndex:
    dims: tuple
    seed: int
    offsets: np.ndarray       # bit offset of each group's filter (int64)
    sizes: np.ndarray         # bits per group (int64)
    hashes: np.ndarray        # k per group (uint8)
    bits: np.ndarray          # concatenated packed filters (uint8)
    enum_limit: int
    distinct: np.ndarray      # distinct keys per group (build-time diagnostic, not resident)
    build_seconds: float = 0.0
    measured_fpr: float = float('nan')
    version: tuple = None

    @property
    def memory_bytes(self):
        return int(self.bits.nbytes + self.offsets.nbytes + self.sizes.nbytes + self.hashes.nbytes
                   + HEADER + PER_DIM * len(self.dims))

    @classmethod
    def build(cls, cols, offsets, dims, budget, seed=71, enum_limit=64, max_k=12):
        start = perf_counter()
        groups = len(offsets) - 1
        fixed = HEADER + PER_DIM * len(dims) + groups * (8 + 8 + 1)
        total_bits = (budget - fixed) * 8
        if total_bits < 64 * groups:
            return None
        for d in dims:
            if not cols[d][2]:
                return None           # composite membership only over integer columns
        valid = np.ones(offsets[-1], dtype=bool)
        for d in dims:
            valid &= cols[d][1]
        keys = composite_hash([cols[d][0] for d in dims], seed)
        per_group = []
        for g in range(groups):
            a, b = offsets[g], offsets[g + 1]
            per_group.append(np.unique(keys[a:b][valid[a:b]]))
        distinct = np.array([len(k) for k in per_group], dtype=np.int64)
        # Bits proportional to distinct keys (the FPR-optimal split), 64-bit aligned.
        share = np.maximum(distinct, 1) / max(1, int(np.maximum(distinct, 1).sum()))
        sizes = np.maximum(64, (np.floor(share * total_bits / 64) * 64)).astype(np.int64)
        while sizes.sum() > total_bits:
            sizes[np.argmax(sizes)] -= 64
        k = np.clip(np.round(sizes / np.maximum(distinct, 1) * math.log(2)), 1, max_k).astype(np.uint8)
        offs = np.concatenate([[0], np.cumsum(sizes)[:-1]]).astype(np.int64)
        raw = np.zeros(int(sizes.sum()), dtype=bool)
        for g, kg in enumerate(per_group):
            if kg.size:
                pos = cls._positions(kg, int(sizes[g]), int(k[g]))
                raw[offs[g] + pos.ravel()] = True
        bloom = cls(tuple(dims), seed, offs, sizes, k, np.packbits(raw), enum_limit, distinct,
                    perf_counter() - start)
        bloom.measured_fpr = bloom._probe_fpr(cols, per_group)
        return bloom

    @staticmethod
    def _positions(keys, m, k):
        h1 = _mix(keys ^ np.uint64(0x9E3779B97F4A7C15))
        h2 = _mix(keys ^ np.uint64(0xC2B2AE3D27D4EB4F)) | np.uint64(1)
        i = np.arange(k, dtype=np.uint64)
        with np.errstate(over='ignore'):
            return ((h1[:, None] + i[None, :] * h2[:, None]) % np.uint64(m)).astype(np.int64)

    def _test(self, g, keys):
        m, k = int(self.sizes[g]), int(self.hashes[g])
        pos = self._positions(keys, m, k) + self.offsets[g]
        byte, bit = pos >> 3, 7 - (pos & 7)
        return ((self.bits[byte] >> bit) & 1).astype(bool).all(axis=1)

    def _probe_fpr(self, cols, per_group, probes=2000):
        """Empirical FPR: random absent composite keys from the column domains."""
        rng = np.random.default_rng(self.seed)
        domains = [(int(cols[d][0][cols[d][1]].min()), int(cols[d][0][cols[d][1]].max())) for d in self.dims]
        fp = tested = 0
        for g, present in enumerate(per_group):
            vals = [rng.integers(lo, hi + 1, probes) for lo, hi in domains]
            keys = composite_hash(vals, self.seed)
            absent = keys[~np.isin(keys, present)]
            if absent.size:
                fp += int(self._test(g, absent).sum())
                tested += absent.size
        return fp / tested if tested else float('nan')

    def support(self, query):
        """('equality'|'enumerated', keys) or (reason, None) when it cannot help."""
        terms = dict(query.terms)
        choices = []
        for d in self.dims:
            iv = terms.get(d)
            if iv is None:
                return 'unconstrained_dimension', None
            if iv.lower is None or iv.upper is None:
                return 'open_range', None
            if not all(float(v).is_integer() for v in (iv.lower, iv.upper)):
                return 'non_integer_range', None
            lo = int(iv.lower) + (0 if iv.lower_closed else 1)
            hi = int(iv.upper) - (0 if iv.upper_closed else 1)
            choices.append(np.arange(lo, hi + 1, dtype=np.int64))
        count = int(np.prod([len(c) for c in choices]))
        if count == 0:
            return 'equality', np.empty(0, dtype=np.uint64)
        if count > self.enum_limit:
            return 'range_too_large', None
        grids = np.meshgrid(*choices, indexing='ij')
        keys = composite_hash([g.ravel() for g in grids], self.seed)
        return ('equality' if count == 1 else 'enumerated'), keys

    def may_contain(self, query, version=None):
        groups = len(self.sizes)
        if stale(self, version):
            return np.ones(groups, dtype=bool), 'stale_index'
        kind, keys = self.support(query)
        if keys is None:
            return np.ones(groups, dtype=bool), kind
        if keys.size == 0:
            return np.zeros(groups, dtype=bool), kind
        return self._test_all(keys), kind

    def _test_all(self, keys):
        """Vectorized over every group: any key whose k bits are all set (maybe present)."""
        h1 = _mix(keys ^ np.uint64(0x9E3779B97F4A7C15))
        h2 = _mix(keys ^ np.uint64(0xC2B2AE3D27D4EB4F)) | np.uint64(1)
        kmax = int(self.hashes.max())
        i = np.arange(kmax, dtype=np.uint64)
        m = self.sizes.astype(np.uint64)
        with np.errstate(over='ignore'):
            pos = (h1[None, :, None] + i[None, None, :] * h2[None, :, None]) % m[:, None, None]
        pos = pos.astype(np.int64) + self.offsets[:, None, None]
        bit = ((self.bits[pos >> 3] >> (7 - (pos & 7))) & 1).astype(bool)
        bit |= (np.arange(kmax)[None, None, :] >= self.hashes[:, None, None])  # unused hash slots
        return bit.all(axis=2).any(axis=1)


# ------------------------------------------------- workload-independent certificates

def independent_certificate_workload(cols, dims, scales=(4, 8, 16, 32)):
    """Candidate regions from fixed tilings of the observed column domains only.

    Each tile at each scale is one candidate, observed once (a uniform prior), so the
    existing verification + greedy selection chooses among them without query input.
    """
    w = Workload()
    domains = []
    for d in dims:
        vals, valid, is_int = cols[d]
        if not is_int:
            raise ValueError('Certificate regions use integer intervals; %s is not integer' % d)
        v = vals[valid]
        domains.append((int(v.min()), int(v.max())))
    for s in scales:
        edges = []
        for lo, hi in domains:
            e = np.unique(np.ceil(np.linspace(lo, hi + 1, s + 1))).astype(np.int64).tolist()
            edges.append([(int(a), int(b) - 1) for a, b in zip(e[:-1], e[1:]) if b - 1 >= a])
        for cell in np.ndindex(*[len(e) for e in edges]):
            w.observe(R.of(**{d: I(*edges[i][c]) for i, (d, c) in enumerate(zip(dims, cell))}))
    return w
