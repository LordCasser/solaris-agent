"""Receipt staging shared by the coordination tools and the wait resume."""

from ...tool import dispatch, evidence, model_projection, receipt
from ..main import append_messages


def succeed(carrier, record, call, prepared, value, staged=(), *, adopt=None,
            sources=None) -> None:
    """Append success, then adopt a pending child or mirror the ordinary batch.

    `sources` is the material set this successful result actually read, when
    the handler had to resolve it beyond the call's declared tool sources. It
    freezes on the call record so a later re-send of the same receipt keeps
    checking the original material instead of the current declaration.

    A call that already left ``running`` keeps that ending. Admission may
    commit a ready wait before its suspended driver resumes, and the late
    driver must not write a second receipt.
    """
    existing = carrier._calls.get(call["callRef"])
    if existing is not None and existing.get("status") != "running":
        return
    dispatch.check_execution(carrier)
    directory = evidence.artifacts_dir(carrier)
    evidence_record = evidence.shape(value, directory)
    content = model_projection.project(evidence_record, None, directory)
    base = carrier._calls.get(call["callRef"]) or receipt.new_call(call, record)
    terminal = {**base, "status": "succeeded", "prepared": prepared,
                "evidence": evidence_record}
    if sources is not None:
        terminal["sources"] = list(sources)
    batch = [*staged, {"id": "call:" + call["callRef"], "value": terminal}]
    _pair(batch, carrier, record, call, content, False)
    carrier._append(batch)
    if adopt is None:
        carrier._apply_batch(batch)
    else:
        adopt(batch)


def fail(carrier, record, call, error) -> None:
    """Commit one failed coordination call; the conversation continues after it."""
    base = carrier._calls.get(call["callRef"]) or receipt.new_call(call, record)
    failure = receipt.failure(error.code, details=error.details)
    terminal = {**base, "status": "failed", "error": failure}
    batch = [{"id": "call:" + call["callRef"], "value": terminal}]
    _pair(batch, carrier, record, call,
          receipt.error_text(failure["code"], failure.get("details")), True)
    carrier._append(batch)
    carrier._apply_batch(batch)


def reject(carrier, record, call, code) -> None:
    """Commit one never-dispatched coordination call as not-executed."""
    receipt.commit(carrier, receipt.rejected(call, record, code),
                   receipt.tool_value(record["turnId"], call,
                                      receipt.error_text(code), True))


def _pair(batch, carrier, record, call, content, is_error) -> None:
    """Append the paired tool message after the staged batch entries."""
    message = receipt.tool_value(record["turnId"], call, content, is_error)
    append_messages(batch, carrier.conversation, [message])
