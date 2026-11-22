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
    content, continuation = _project_receipt(
        carrier, call, evidence_record, directory)
    base = carrier._calls.get(call["callRef"]) or receipt.new_call(call, record)
    terminal = {**base, "status": "succeeded", "prepared": prepared,
                "evidence": evidence_record}
    if continuation is not None:
        terminal["continuation"] = continuation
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


def _project_receipt(carrier, call, evidence_record, directory):
    """The model text, plus a producer link when this call can publish one.

    Coordination success and wait resume both pass their own call ref and
    the session that owns the journal. A truncated display then uses the
    same `p1.` receipt as an ordinary tool. A call with no identity cannot
    name a producer and keeps the original artifact marker.
    """
    call_ref = call.get("callRef") if isinstance(call, dict) else None
    if not isinstance(call_ref, str) or not call_ref:
        return model_projection.project(evidence_record, None, directory), None
    from ...tool.batch import _committed_session_id
    return model_projection.receipt_projection(
        evidence_record, None, directory,
        producer=model_projection.Producer(
            call_ref, lambda: _committed_session_id(carrier)))


def _pair(batch, carrier, record, call, content, is_error) -> None:
    """Append the paired tool message after the staged batch entries."""
    message = receipt.tool_value(record["turnId"], call, content, is_error)
    append_messages(batch, carrier.conversation, [message])
