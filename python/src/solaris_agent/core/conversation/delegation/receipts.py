"""Receipt staging shared by the coordination tools and the wait resume."""

import json

from ...tool import dispatch, evidence, model_projection, receipt
from ..main import append_messages


def succeed(carrier, record, call, prepared, value, staged=(), *, adopt=None) -> None:
    """Append success, then adopt a pending child or mirror the ordinary batch."""
    dispatch.check_execution(carrier)
    directory = evidence.artifacts_dir(carrier)
    evidence_record = evidence.shape(value, directory)
    content = model_projection.project(evidence_record, None, directory)
    base = carrier._calls.get(call["callRef"]) or receipt.new_call(call, record)
    terminal = {**base, "status": "succeeded", "prepared": prepared,
                "evidence": evidence_record}
    batch = [*staged, {"id": "call:" + call["callRef"], "value": terminal}]
    _pair(batch, carrier, record, call, content, False)
    carrier.append(batch)
    if adopt is None:
        carrier.apply_batch(batch)
    else:
        adopt(batch)


def fail(carrier, record, call, error) -> None:
    """Commit one failed coordination call; the conversation continues after it."""
    base = carrier._calls.get(call["callRef"]) or receipt.new_call(call, record)
    failure = receipt.failure(error.code)
    if error.details is not None:
        failure["details"] = error.details
    terminal = {**base, "status": "failed", "error": failure}
    batch = [{"id": "call:" + call["callRef"], "value": terminal}]
    text = failure["message"]
    if error.details is not None:
        text += " " + json.dumps(error.details, ensure_ascii=False)
    _pair(batch, carrier, record, call, text, True)
    carrier.append(batch)
    carrier.apply_batch(batch)


def reject(carrier, record, call, code) -> None:
    """Commit one never-dispatched coordination call as not-executed."""
    receipt.commit(carrier, receipt.rejected(call, record, code),
                   receipt.tool_value(record["turnId"], call,
                                      receipt.error_text(code), True))


def _pair(batch, carrier, record, call, content, is_error) -> None:
    """Append the paired tool message after the staged batch entries."""
    message = receipt.tool_value(record["turnId"], call, content, is_error)
    append_messages(batch, carrier.conversation, [message])
