"""Tool argument byte bounds (1 MiB raw limit, 64 KiB artifact offloading)."""

import hashlib
import json
import os
import tempfile
from pathlib import Path
from typing import Any

from ...errors import ServiceError

MAX_RAW_ARGUMENTS_BYTES = 1024 * 1024
INLINE_ARGUMENT_BYTES = 64 * 1024


def is_oversized_raw_arguments(raw_arguments: str) -> bool:
    return len(raw_arguments.encode("utf-8")) > MAX_RAW_ARGUMENTS_BYTES


def _write_artifact_bytes(artifacts_dir: Path, payload: bytes) -> dict[str, Any]:
    digest = hashlib.sha256(payload).hexdigest()
    artifacts_dir.mkdir(parents=True, exist_ok=True)
    target = artifacts_dir / f"{digest}.json"
    if not target.exists():
        tmp = None
        try:
            with tempfile.NamedTemporaryFile(dir=artifacts_dir, prefix=".arg-", delete=False) as fh:
                tmp = Path(fh.name)
                fh.write(payload)
                fh.flush()
                os.fsync(fh.fileno())
            os.replace(tmp, target)
            tmp = None
        except OSError:
            raise ServiceError("storage-failed", 503) from None
        finally:
            if tmp is not None:
                try:
                    tmp.unlink(missing_ok=True)
                except OSError:
                    pass
    return {"artifactRef": digest, "bytes": len(payload)}


def persist_raw_arguments(raw_arguments: str, artifacts_dir: Path) -> str | dict[str, Any]:
    """Keep raw arguments inline up to 64 KiB, otherwise offload to content-addressed artifact."""
    encoded = raw_arguments.encode("utf-8")
    if len(encoded) <= INLINE_ARGUMENT_BYTES:
        return raw_arguments
    payload = json.dumps({"raw": raw_arguments}, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
    return _write_artifact_bytes(artifacts_dir, payload)


def reference_prepared(prepared: Any, artifacts_dir: Path) -> Any:
    """Keep prepared args inline up to 64 KiB, otherwise store artifact reference."""
    try:
        payload = json.dumps(prepared, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
    except (TypeError, ValueError):
        return None
    if len(payload) <= INLINE_ARGUMENT_BYTES:
        return prepared
    return _write_artifact_bytes(artifacts_dir, payload)


def resolve_prepared_reference(value: Any, artifacts_dir: Path) -> Any:
    """Hydrate a possibly artifact-offloaded prepared argument value (``bytes > 65536``)."""
    if (
        isinstance(value, dict)
        and set(value) == {"artifactRef", "bytes"}
        and isinstance(value.get("artifactRef"), str)
        and type(value.get("bytes")) is int
        and value["bytes"] > INLINE_ARGUMENT_BYTES
    ):
        target = artifacts_dir / f"{value['artifactRef']}.json"
        if not target.is_file():
            raise ServiceError("artifact-unavailable", 503)
        return json.loads(target.read_text(encoding="utf-8"))
    return value
