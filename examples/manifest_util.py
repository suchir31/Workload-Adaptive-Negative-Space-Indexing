"""Shared run-manifest helper for the 2026-12 research extensions."""
import hashlib
import json
import platform
import subprocess
import sys
from pathlib import Path


def sha256(path, chunk=1 << 22):
    h = hashlib.sha256()
    with open(path, 'rb') as f:
        while True:
            b = f.read(chunk)
            if not b:
                break
            h.update(b)
    return h.hexdigest()


def _git(*args):
    try:
        return subprocess.check_output(['git', *args], text=True, stderr=subprocess.DEVNULL).strip()
    except Exception:
        return 'unknown'


def machine():
    info = dict(platform=platform.platform(), machine=platform.machine(), python=sys.version.split()[0])
    try:
        info['cpu'] = subprocess.check_output(['sysctl', '-n', 'machdep.cpu.brand_string'], text=True).strip()
        info['ncpu'] = int(subprocess.check_output(['sysctl', '-n', 'hw.ncpu'], text=True))
        info['memory_bytes'] = int(subprocess.check_output(['sysctl', '-n', 'hw.memsize'], text=True))
    except Exception:
        pass
    return info


def versions():
    out = {}
    for name in ('pyarrow', 'duckdb', 'numpy'):
        try:
            out[name] = __import__(name).__version__
        except Exception:
            out[name] = None
    return out


REPO = Path(__file__).resolve().parent.parent


def rel(path):
    """Repo-relative form of a path, so manifests carry no local directories."""
    p = Path(path)
    try:
        return str(p.resolve().relative_to(REPO))
    except ValueError:
        return p.name if p.is_absolute() else str(p)


def _strip_root(obj):
    root = str(REPO)
    if isinstance(obj, str):
        return obj.replace(root + '/', '').replace(root, '.')
    if isinstance(obj, dict):
        return {_strip_root(k): _strip_root(v) for k, v in obj.items()}
    if isinstance(obj, (list, tuple)):
        return [_strip_root(v) for v in obj]
    return obj


def write_manifest(root, inputs=(), **extra):
    """inputs: iterable of paths; each is hashed in full (SHA-256).

    All paths are written relative to the repository root.
    """
    root = Path(root)
    argv = [rel(a) if Path(a).is_absolute() else a for a in sys.argv]
    doc = dict(
        commit=_git('rev-parse', 'HEAD'),
        branch=_git('rev-parse', '--abbrev-ref', 'HEAD'),
        dirty=bool(_git('status', '--porcelain', '--untracked-files=no')),
        command=' '.join([Path(sys.executable).name] + argv),
        machine=machine(),
        versions=versions(),
        inputs={rel(p): dict(bytes=Path(p).stat().st_size, sha256=sha256(p)) for p in inputs},
    )
    doc.update(extra)
    doc = _strip_root(json.loads(json.dumps(doc, default=str)))
    (root / 'manifest.json').write_text(json.dumps(doc, indent=1) + '\n')
    return doc
