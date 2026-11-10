"""Hash deployed sources and dependency locks to identify recovery dependencies."""
import hashlib
from pathlib import Path


def hash_artifacts(paths):
    digest = hashlib.sha256()
    for source in paths:
        path = Path(source)
        files = sorted(p for p in path.rglob("*") if p.is_file() and "__pycache__" not in p.parts) if path.is_dir() else [path]
        for file in files:
            data = file.read_bytes()
            digest.update(str(len(data)).encode() + b":" + data)
    return digest.hexdigest()
