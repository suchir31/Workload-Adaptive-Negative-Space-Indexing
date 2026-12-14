"""Soundness fuzzing of CertSkip row-group skipping, with a mechanism ablation.

System under test (unchanged frozen core): Phase3CertSkip.train (native exact
verification, greedy selection, compiled bitmap index) and the native planner
Reader.plan_indexed (statistics pruning + certificate lookup), on random Parquet
files. For every (file, query) case the skip set is compared with a brute-force
scan: a skipped row group must contain no matching row.

Mechanism ablation: the skip decision is re-implemented as a small Python
reference model. With every switch enabled the model must produce exactly the
native skip set on every case (checked). Test-only switches then disable one
mechanism at a time inside the model:

  containment  - certificate used when its region merely intersects the query
  version      - certificate lookup ignores the file-version token
  null_scope   - verification drops rows with a NULL in any column (drop_null),
                 instead of letting a NULL falsify only its own column's term
  boundary_cov - containment compares endpoints by value, ignoring open/closed
  boundary_stat- min/max pruning treats an equal endpoint as excluded regardless
                 of closure

Float columns (with -0.0, NaN, +/-inf) are present as payload; float predicates
are outside the predicate language and every attempt must be rejected.

Default run: 10,000 cases (50 files x 200 queries), seed 20261213.
Full reported run (1,000,000 cases):
  python -m examples.soundness_fuzz --output results/soundness-fuzz-<date> \
      --files 5000 --queries-per-file 200 --streams 50
"""
import argparse
import csv
import json
import os
import random
import sys
import tempfile
import time
from multiprocessing import Pool
from pathlib import Path

import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq

from certskip import Phase3CertSkip, _native
from certskip.engine import Workload, _version, _stats_exclude
from certskip.predicates import Interval as I, Region as R

MUTANTS = ('containment', 'version', 'null_scope', 'boundary_cov', 'boundary_stat')
I64 = (-2 ** 63, 2 ** 63 - 1)
I32 = (-2 ** 31, 2 ** 31 - 1)
U8 = (0, 255)
INT_COLS = {'a': (pa.int64(), I64), 'b': (pa.int32(), I32), 'u': (pa.uint8(), U8)}
STRINGS = ['', 'a', 'b', 'ab']
FLOATS = [0.0, -0.0, float('nan'), float('inf'), float('-inf'), 1.5, -1.5]
SCHEMA = pa.schema([('a', pa.int64()), ('b', pa.int32()), ('u', pa.uint8()),
                    ('s', pa.string()), ('f', pa.float64())])


def int_domain(col):
    lo, hi = INT_COLS[col][1]
    small = [v for v in range(-3, 4) if lo <= v <= hi]
    return small + [lo, lo + 1, hi - 1, hi]


# ---------------------------------------------------------------- data
def random_group(rng, n, null_p):
    cols = {}
    for c in INT_COLS:
        dom = int_domain(c)
        mode = rng.random()
        if mode < 0.15:                    # constant group: tight min/max
            v = rng.choice(dom)
            vals = [v] * n
        elif mode < 0.25:                  # all-null column chunk
            vals = [None] * n
        else:
            vals = [rng.choice(dom) if rng.random() > 0.2 else rng.randint(-3, 3) for _ in range(n)]
            vals = [min(max(v, INT_COLS[c][1][0]), INT_COLS[c][1][1]) for v in vals]
        cols[c] = [None if (v is not None and rng.random() < null_p) else v for v in vals]
    cols['s'] = [None if rng.random() < null_p else rng.choice(STRINGS) for _ in range(n)]
    cols['f'] = [None if rng.random() < null_p else rng.choice(FLOATS) for _ in range(n)]
    return cols


def random_file(rng):
    g = rng.randint(2, 6)
    null_p = rng.choice([0.0, 0.05, 0.2, 0.5])
    return [random_group(rng, rng.randint(1, 40), null_p) for _ in range(g)]


def write_parquet(groups, path):
    tmp = str(path) + '.tmp'
    with pq.ParquetWriter(tmp, SCHEMA) as w:
        for g in groups:
            t = pa.table({k: pa.array(g[k], type=SCHEMA.field(k).type) for k in SCHEMA.names})
            w.write_table(t, row_group_size=len(g['a']))
    os.replace(tmp, path)


def to_numpy(groups):
    out = []
    for g in groups:
        d = {}
        for c in INT_COLS:
            valid = np.array([v is not None for v in g[c]])
            d[c] = (np.array([0 if v is None else v for v in g[c]], dtype=np.int64), valid)
        d['s'] = (np.array(['' if v is None else v for v in g['s']], dtype=object),
                  np.array([v is not None for v in g['s']]))
        any_null = np.zeros(len(g['a']), dtype=bool)
        for c in SCHEMA.names:
            any_null |= np.array([v is None for v in g[c]])
        d['_any_null'] = any_null
        d['_n'] = len(g['a'])
        out.append(d)
    return out


# ---------------------------------------------------------------- regions
def random_int_interval(rng, col):
    lo_t, hi_t = INT_COLS[col][1]
    dom = int_domain(col)
    pick = lambda: min(max(rng.choice(dom) + rng.choice([-1, 0, 0, 1]), lo_t), hi_t)
    kind = rng.random()
    while True:
        lc, uc = rng.random() < 0.5, rng.random() < 0.5
        if kind < 0.15:
            return I(pick(), None, lc, True)
        if kind < 0.3:
            return I(None, pick(), True, uc)
        x, y = sorted((pick(), pick()))
        if x == y:
            lc = uc = True
        try:
            return I(x, y, lc, uc)
        except ValueError:
            continue


def random_region(rng):
    cols = rng.sample(['a', 'b', 'u', 's'], rng.randint(1, 3))
    terms = {}
    for c in cols:
        terms[c] = I.eq(rng.choice(STRINGS)) if c == 's' else random_int_interval(rng, c)
    return R.of(**terms)


def shrink(rng, iv, col):
    """A sub-interval (often with equal endpoints and flipped closure flags)."""
    if col == 's':
        return iv
    lo_t, hi_t = INT_COLS[col][1]
    lo, hi, lc, uc = iv.lower, iv.upper, iv.lower_closed, iv.upper_closed
    for _ in range(10):
        nlo = lo if lo is None or rng.random() < 0.5 else min(lo + rng.randint(0, 2), hi_t)
        nhi = hi if hi is None or rng.random() < 0.5 else max(hi - rng.randint(0, 2), lo_t)
        if lo is None and rng.random() < 0.3:
            nlo = rng.choice(int_domain(col))
        if hi is None and rng.random() < 0.3:
            nhi = rng.choice(int_domain(col))
        nlc = lc if rng.random() < 0.6 else not lc
        nuc = uc if rng.random() < 0.6 else not uc
        try:
            return I(nlo, nhi, nlc, nuc)
        except ValueError:
            continue
    return iv


def derived_query(rng, base):
    terms = {c: shrink(rng, iv, c) for c, iv in base.terms}
    if rng.random() < 0.3:
        extra = rng.choice(['a', 'b', 'u', 's'])
        if extra not in terms:
            terms[extra] = I.eq(rng.choice(STRINGS)) if extra == 's' else random_int_interval(rng, extra)
    return R.of(**terms)


# ---------------------------------------------------------------- reference model
def iv_tuple(iv):
    return (iv.lower, iv.upper, iv.lower_closed, iv.upper_closed)


def region_key(region):
    return tuple((c, iv_tuple(iv)) for c, iv in region.terms)


def covers_ref(cert, query, boundary=True):
    q = dict(query)
    for c, (lo, hi, lc, uc) in cert:
        if c not in q:
            return False
        qlo, qhi, qlc, quc = q[c]
        if type(lo if lo is not None else hi) is not type(qlo if qlo is not None else qhi):
            return False
        if lo is not None:
            if qlo is None or qlo < lo:
                return False
            if boundary and qlo == lo and qlc and not lc:
                return False
        if hi is not None:
            if qhi is None or qhi > hi:
                return False
            if boundary and qhi == hi and quc and not uc:
                return False
    return True


def intersects_ref(cert, query):
    """Mutant (a): the two boxes share at least one integer/string point."""
    q = dict(query)
    for c, (lo, hi, lc, uc) in cert:
        if c not in q:
            continue
        qlo, qhi, qlc, quc = q[c]
        if type(lo if lo is not None else hi) is not type(qlo if qlo is not None else qhi):
            return False
        if type(lo if lo is not None else hi) is str:
            if lo != qlo:
                return False
            continue
        a = max(_eff_lo(lo, lc), _eff_lo(qlo, qlc))
        b = min(_eff_hi(hi, uc), _eff_hi(qhi, quc))
        if a > b:
            return False
    return True


def _eff_lo(v, closed):
    return -float('inf') if v is None else (v if closed else v + 1)


def _eff_hi(v, closed):
    return float('inf') if v is None else (v if closed else v - 1)


def stats_exclude_boundary_mutant(metadata, query):
    """Mutant (d2): equal endpoints exclude regardless of closure."""
    if _stats_exclude(metadata, query):
        return True
    columns = {metadata.column(i).path_in_schema: metadata.column(i) for i in range(metadata.num_columns)}
    for name, bound in query.terms:
        st = columns[name].statistics if name in columns else None
        if st is None or not st.has_min_max or type(st.min) is not int:
            continue
        if bound.lower is not None and st.max == bound.lower:
            return True
        if bound.upper is not None and st.min == bound.upper:
            return True
    return False


def group_matches(gd, query, drop_null=False):
    n = gd['_n']
    mask = np.ones(n, dtype=bool)
    if drop_null:
        mask &= ~gd['_any_null']
    for c, iv in query.terms:
        vals, valid = gd[c]
        m = valid.copy()
        if iv.lower is not None:
            m &= np.asarray((vals > iv.lower) | ((vals == iv.lower) & iv.lower_closed), dtype=bool)
        if iv.upper is not None:
            m &= np.asarray((vals < iv.upper) | ((vals == iv.upper) & iv.upper_closed), dtype=bool)
        mask &= m
        if not mask.any():
            return False
    return bool(mask.any())


# ---------------------------------------------------------------- one file
def run_file(args):
    file_idx, seed, queries_per_file, workdir, replace_p = args
    rng = random.Random(seed * 1_000_003 + file_idx)
    path = Path(workdir) / f'fuzz_{os.getpid()}.parquet'
    groups = random_file(rng)
    write_parquet(groups, path)
    training = [random_region(rng) for _ in range(rng.randint(3, 14))]
    w = Workload()
    for t in training:
        w.observe(t, rng.randint(1, 5))
    strategy = rng.choice(['queries', 'refined'])
    out = dict(file=file_idx, cases=0, wrong=0, wrong_groups=0, native_skips=0, cert_skips=0,
               stat_skips=0, model_disagreements=0, float_rejected=0, float_attempts=0,
               replaced=0, certificates=0, first={m: None for m in MUTANTS},
               mutant_wrong={m: 0 for m in MUTANTS}, mutant_wrong_groups={m: 0 for m in MUTANTS},
               examples=[])
    with Phase3CertSkip([str(path)], memory_budget=1 << 20, candidate_strategy=strategy,
                        bypass=False, epoch_size=10 ** 9, window_size=10 ** 9) as s:
        s.train(w)
        nidx = s.index._native_idx
        certs = nidx.certificates()
    out['certificates'] = len(certs)
    by_region = {}
    for (_p, ver, g, reg, _b) in certs:
        key = region_key(R.from_dict(reg))
        by_region.setdefault(key, set()).add(g)
    cert_version = certs[0][1] if certs else None
    train_np = to_numpy(groups)
    # Regions considered by the null-scope mutant: training regions plus selected certificates.
    regions_all = {region_key(t): t for t in training}
    for (_p, _v, _g, reg, _b) in certs:
        r = R.from_dict(reg)
        regions_all.setdefault(region_key(r), r)
    null_mut = {}
    for key, r in regions_all.items():
        gs = {g for g, gd in enumerate(train_np) if not group_matches(gd, r, drop_null=True)}
        if gs:
            null_mut[key] = gs

    replaced = rng.random() < replace_p
    if replaced:  # the file at this path is atomically replaced after the index was built
        groups = random_file(rng)
        while len(groups) < 2:
            groups = random_file(rng)
        write_parquet(groups, path)
        out['replaced'] = 1
    data_np = to_numpy(groups)

    # Float predicates must be rejected by the predicate language.
    for fv in (0.0, -0.0, float('nan'), float('inf')):
        out['float_attempts'] += 1
        try:
            I(fv, fv)
        except (ValueError, TypeError):
            out['float_rejected'] += 1
    out['float_attempts'] += 1
    try:
        R.of(f=I(0, 1)).validate(SCHEMA)
    except (ValueError, TypeError):
        out['float_rejected'] += 1

    with open(path, 'rb') as handle:
        version = _version(handle)
        reader = _native.Reader(handle.fileno())
        meta = pq.ParquetFile(handle).metadata
        ngroups = meta.num_row_groups
        gmeta = [meta.row_group(g) for g in range(ngroups)]
        for qi in range(queries_per_file):
            case = file_idx * queries_per_file + qi
            r = rng.random()
            if r < 0.45 and training:
                q = derived_query(rng, rng.choice(training))
            elif r < 0.6 and certs:
                q = derived_query(rng, R.from_dict(rng.choice(certs)[3]))
            else:
                q = random_region(rng)
            qd = q.to_dict()
            surviving, st = reader.plan_indexed(str(path.resolve()), version, qd, nidx)
            native_skip = set(range(ngroups)) - set(surviving)
            truth = [group_matches(gd, q) for gd in data_np]
            qk = region_key(q)
            stat = {g for g in range(ngroups) if _stats_exclude(gmeta[g], q)}
            ver_ok = version == cert_version
            cert = set()
            if ver_ok:
                for key, gs in by_region.items():
                    if covers_ref(key, qk):
                        cert |= gs
            ref_skip = stat | {g for g in cert if g < ngroups}
            out['cases'] += 1
            out['native_skips'] += len(native_skip)
            out['cert_skips'] += st.row_groups_skipped_by_certificates
            out['stat_skips'] += st.row_groups_skipped_by_statistics
            if ref_skip != native_skip:
                out['model_disagreements'] += 1
            bad = [g for g in native_skip if truth[g]]
            if bad:
                out['wrong'] += 1
                out['wrong_groups'] += len(bad)
                out['examples'].append(dict(case=case, query=qd, groups=bad))
            # --- mutants, one at a time
            mut = {}
            c_int = set()
            if ver_ok:
                for key, gs in by_region.items():
                    if intersects_ref(key, qk):
                        c_int |= gs
            mut['containment'] = stat | c_int
            c_ver = set()
            for key, gs in by_region.items():
                if covers_ref(key, qk):
                    c_ver |= gs
            mut['version'] = stat | c_ver
            c_null = set()
            if ver_ok:
                for key, gs in null_mut.items():
                    if covers_ref(key, qk):
                        c_null |= gs
            mut['null_scope'] = stat | c_null
            c_bnd = set()
            if ver_ok:
                for key, gs in by_region.items():
                    if covers_ref(key, qk, boundary=False):
                        c_bnd |= gs
            mut['boundary_cov'] = stat | c_bnd
            mut['boundary_stat'] = {g for g in range(ngroups)
                                    if stats_exclude_boundary_mutant(gmeta[g], q)} | cert
            for m, skip in mut.items():
                wrong = [g for g in skip if g < ngroups and truth[g]]
                if wrong:
                    out['mutant_wrong'][m] += 1
                    out['mutant_wrong_groups'][m] += len(wrong)
                    if out['first'][m] is None:
                        out['first'][m] = case
    return out


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument('--output', required=True, type=Path)
    p.add_argument('--files', type=int, default=50,
                   help='random files; default 50 x 200 queries = 10,000 cases. '
                        'The reported 1,000,000-case run used --files 5000 --queries-per-file 200 --streams 50')
    p.add_argument('--queries-per-file', type=int, default=200)
    p.add_argument('--seed', type=int, default=20261213)
    p.add_argument('--replace-p', type=float, default=0.25)
    p.add_argument('--workers', type=int, default=os.cpu_count())
    p.add_argument('--streams', type=int, default=50,
                   help='split the case sequence into this many independent streams for N-to-first-failure stats')
    a = p.parse_args()
    root = a.output.resolve()
    root.mkdir(parents=True, exist_ok=False)
    started = time.perf_counter()
    with tempfile.TemporaryDirectory() as work:
        jobs = [(i, a.seed, a.queries_per_file, work, a.replace_p) for i in range(a.files)]
        with Pool(a.workers) as pool:
            results = sorted(pool.imap_unordered(run_file, jobs, chunksize=4), key=lambda r: r['file'])
    elapsed = time.perf_counter() - started
    total = sum(r['cases'] for r in results)
    q = a.queries_per_file
    per_stream = a.files // a.streams
    summary = dict(
        cases=total, files=a.files, queries_per_file=q, seconds=round(elapsed, 1),
        wrong_skip_cases=sum(r['wrong'] for r in results),
        wrong_skip_groups=sum(r['wrong_groups'] for r in results),
        native_skipped_groups=sum(r['native_skips'] for r in results),
        certificate_skipped_groups=sum(r['cert_skips'] for r in results),
        statistics_skipped_groups=sum(r['stat_skips'] for r in results),
        model_disagreements=sum(r['model_disagreements'] for r in results),
        float_predicates_rejected=f"{sum(r['float_rejected'] for r in results)}/{sum(r['float_attempts'] for r in results)}",
        files_replaced_after_build=sum(r['replaced'] for r in results),
        certificates_built=sum(r['certificates'] for r in results),
        examples=[e for r in results for e in r['examples']][:20],
        mutants={})
    rows = []
    for m in MUTANTS:
        firsts = [r['first'][m] for r in results if r['first'][m] is not None]
        stream_first = []
        for s in range(a.streams):
            lo, hi = s * per_stream * q, (s + 1) * per_stream * q
            f = [x - lo for x in firsts if lo <= x < hi]
            stream_first.append(min(f) + 1 if f else None)
        found = [x for x in stream_first if x is not None]
        wc = sum(r['mutant_wrong'][m] for r in results)
        info = dict(first_counterexample_case=(min(firsts) + 1) if firsts else None,
                    wrong_skip_cases=wc, wrong_skip_groups=sum(r['mutant_wrong_groups'][m] for r in results),
                    rate_per_case=wc / total,
                    streams=a.streams, stream_cases=per_stream * q, streams_detected=len(found),
                    stream_first_median=float(np.median(found)) if found else None,
                    stream_first_max=max(found) if found else None,
                    stream_first_min=min(found) if found else None)
        summary['mutants'][m] = info
        rows.append(dict(mutant=m, **{k: v for k, v in info.items()}))
    (root / 'summary.json').write_text(json.dumps(summary, indent=1) + '\n')
    with open(root / 'mutants.csv', 'w', newline='') as f:
        wr = csv.DictWriter(f, fieldnames=list(rows[0]))
        wr.writeheader()
        wr.writerows(rows)
    with open(root / 'files.csv', 'w', newline='') as f:
        keys = ['file', 'cases', 'wrong', 'native_skips', 'cert_skips', 'stat_skips',
                'model_disagreements', 'replaced', 'certificates']
        wr = csv.DictWriter(f, fieldnames=keys + [f'first_{m}' for m in MUTANTS])
        wr.writeheader()
        for r in results:
            wr.writerow({**{k: r[k] for k in keys}, **{f'first_{m}': r['first'][m] for m in MUTANTS}})
    sys.path.insert(0, str(Path(__file__).parent))
    from manifest_util import write_manifest
    write_manifest(root, inputs=(), generator='seeded random (Python random.Random)', seed=a.seed,
                   replace_p=a.replace_p, workers=a.workers,
                   inputs_note='inputs are generated per case from the seed; no external files')
    print(json.dumps({k: v for k, v in summary.items() if k != 'examples'}, indent=1))


if __name__ == '__main__':
    main()
