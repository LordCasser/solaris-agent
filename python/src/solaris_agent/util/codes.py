"""Declared status hint of every public service error code.

This dict is the single registry for `ServiceError` codes: an error built
without an explicit status takes its hint from here. Model protocol
classifications (`ModelError`) and persisted terminal reasons (`deadline`,
`internal-error`) carry no service status and are listed in `errors/README.md`.
"""

ERROR_STATUS = {
    "authorization-unavailable": 503,
    "conversation-forbidden": 403,
    "corrupt-session": 503,
    "delegation-capacity": 409,
    "delegation-generation-limit": 409,
    "delegation-key-conflict": 409,
    "delegation-target-not-allowed": 400,
    "forbidden": 403,
    "input-limit": 409,
    "invalid-auth": 400,
    "invalid-branch-id": 400,
    "invalid-callbacks": 400,
    "invalid-change": 400,
    "invalid-channel": 400,
    "invalid-channel-id": 400,
    "invalid-credential": 503,
    "invalid-cursor": 400,
    "invalid-delegation": 400,
    "invalid-head": 400,
    "invalid-input": 400,
    "invalid-instructions": 400,
    "invalid-json": 400,
    "invalid-limits": 400,
    "invalid-model": 400,
    "invalid-models": 400,
    "invalid-output": 400,
    "invalid-output-limit-field": 400,
    "invalid-provider": 400,
    "invalid-provider-id": 400,
    "invalid-provider-url": 400,
    "invalid-read-output": 400,
    "invalid-request-id": 400,
    "invalid-sampling": 400,
    "invalid-session-id": 400,
    "invalid-tool": 400,
    "invalid-workflow-call": 400,
    "missing-end-schema": 400,
    "nothing-to-cancel": 409,
    "observation-too-large": 400,
    "queue-full": 429,
    "record-too-large": 413,
    "reserved-tool-name": 400,
    "rewind-busy": 409,
    "rewind-id-conflict": 409,
    "rewind-point-not-found": 404,
    "server-closed": 503,
    "session-closed": 503,
    "stale-branch": 409,
    "storage-failed": 503,
    "target-finished": 409,
    "truncated-output": 400,
    "unexpected-tool-call": 400,
    "unknown-channel": 404,
    "unknown-provider": 400,
    "unsupported-capability": 400,
    "unsupported-provider": 400,
    "volume-already-open": 409,
    "wait-deadlock": 400,
}


def status_for(code: str) -> int:
    """Return the declared status of one code; undeclared codes stay a 400."""
    return ERROR_STATUS.get(code, 400)
