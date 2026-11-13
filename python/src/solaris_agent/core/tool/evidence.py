"""Tool evidence: inline values, content-addressed artifacts, bounded reads."""

import hashlib
import json
import re
from pathlib import Path

from ...errors import ServiceError

INLINE_LIMIT = 8192
_MAX_SAFE_INTEGER = 2**53 - 1
_SHA256 = re.compile(r"^[0-9a-f]{64}$")


def artifacts_dir(session) -> Path:
    """The session's own artifact directory, beside its journal file.

    Sessions are journal files, not directories, so the session-scoped
    artifact directory lives next to `<sessionId>.jsonl` as
    `<sessionId>.artifacts/`.
    """
    journal_path = Path(session._journal.path)
    return journal_path.parent / (journal_path.stem + ".artifacts")


def serialize(value) -> bytes:
    """Serialize one tool return value; non-JSON values are invalid results."""
    try:
        return json.dumps(value, ensure_ascii=False, allow_nan=False,
                          separators=(",", ":")).encode("utf-8")
    except (TypeError, ValueError):
        raise ServiceError("invalid-tool-result") from None


def ref_for(value) -> str:
    """The content address an inline value would have as an artifact."""
    return hashlib.sha256(serialize(value)).hexdigest()


def materialize(value, directory) -> str:
    """Persist one inline value as an artifact and return its content address.

    Used when a model-visible projection outgrows the inline bound while the
    evidence itself stayed small: the projection points at a readable copy
    instead of a dead `[truncated]` marker.
    """
    data = serialize(value)
    digest = hashlib.sha256(data).hexdigest()
    _write_artifact(directory, digest, data)
    return digest


def owned_refs(record) -> set:
    """Every artifact reference one committed call may expose for reading.

    Arguments, prepared snapshots and evidence are the three places a call
    stores content by reference; an inline value's address is its digest, so
    a projection artifact materialized later resolves to the same call. A
    marker only counts when it *is* the reference form the runtime wrote —
    ordinary arguments that merely carry an `argumentsRef` key do not make
    their target readable.
    """
    refs = set()
    raw = record.get("rawArguments")
    if isinstance(raw, str):
        refs.update(_marker_ref(raw, ("argumentsRef", "bytes")))
    prepared = record.get("prepared")
    if isinstance(prepared, dict):
        refs.update(_marker_ref(prepared, ("preparedRef", "bytes")))
    saved = record.get("evidence")
    if isinstance(saved, dict):
        if isinstance(saved.get("artifactRef"), str):
            refs.add(saved["artifactRef"])
        if "value" in saved:
            refs.add(ref_for(saved["value"]))
    return refs


def _marker_ref(value, keys) -> set:
    """The content address of one persisted marker, when it is that exact shape."""
    parsed = _marker(value, keys)
    if parsed is None:
        return set()
    ref = parsed.get(keys[0])
    return {ref} if isinstance(ref, str) else set()


def _marker(value, keys):
    """The parsed marker object when `value` has exactly those keys."""
    if isinstance(value, str):
        try:
            parsed = json.loads(value)
        except ValueError:
            return None
    else:
        parsed = value
    if not isinstance(parsed, dict) or set(parsed) != set(keys):
        return None
    return parsed


def original_arguments(directory, raw):
    """The model argument string a persisted `rawArguments` value still names.

    Inline text is returned unchanged. The exact ``{"argumentsRef", "bytes"}``
    marker is the content-addressed copy of that string; it is read back and
    decoded. Ordinary arguments that merely contain an `argumentsRef` key are
    not markers. Those two keys with a non-string reference, or a `bytes`
    value that is not a non-negative safe integer, are damaged persisted
    data: prepare would have rejected them, so the marker text is not a
    fallback. A marker whose artifact is missing, mismatched, or not the
    original string is a corrupt session — the marker text is never a
    substitute for the arguments it replaced.
    """
    parsed = _marker(raw, ("argumentsRef", "bytes"))
    if parsed is None or not isinstance(raw, str):
        return raw
    ref = parsed.get("argumentsRef")
    size = parsed.get("bytes")
    if (not isinstance(ref, str) or type(size) is not int or size < 0
            or size > _MAX_SAFE_INTEGER):
        raise ServiceError("corrupt-session", 503)
    try:
        data = read(directory, ref)
    except ServiceError as error:
        raise ServiceError("corrupt-session", 503) from error
    if len(data) != size:
        raise ServiceError("corrupt-session", 503)
    try:
        value = json.loads(data)
    except (ValueError, UnicodeError):
        raise ServiceError("corrupt-session", 503) from None
    if not isinstance(value, str):
        raise ServiceError("corrupt-session", 503)
    return value


def shape(value, directory) -> dict:
    """Build the call's evidence record: inline when small, else an artifact."""
    data = serialize(value)
    if len(data) <= INLINE_LIMIT:
        return {"value": value}
    digest = hashlib.sha256(data).hexdigest()
    _write_artifact(directory, digest, data)
    return {"artifactRef": digest, "bytes": len(data)}


def _write_artifact(directory, digest, data) -> None:
    """Persist one artifact file under its content address; idempotent."""
    try:
        directory.mkdir(parents=True, exist_ok=True)
        path = directory / (digest + ".json")
        if not path.exists():
            path.write_bytes(data)
    except OSError:
        raise ServiceError("storage-failed", 503) from None


def read(directory, artifact_ref) -> bytes:
    """Read one artifact's bytes back, verifying its content address."""
    if not isinstance(artifact_ref, str) or _SHA256.fullmatch(artifact_ref) is None:
        raise ServiceError("artifact-not-found", 503)
    try:
        data = (directory / (artifact_ref + ".json")).read_bytes()
    except OSError:
        raise ServiceError("artifact-not-found", 503) from None
    if hashlib.sha256(data).hexdigest() != artifact_ref:
        raise ServiceError("artifact-not-found", 503)
    return data
