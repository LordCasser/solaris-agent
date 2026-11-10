"""Complete model request facts for isolated journal/history regression fixtures."""
def request_record(ref, payload, *, submission="fixture", purpose="answer", summary_for=None, result=None):
    record = dict(requestRef=ref, model="fixture/model", purpose=purpose,
                  owner=dict(submissionId=submission, deadlineAt=1), payload={"model": "model", **payload})
    if summary_for is not None:
        record["summaryFor"] = summary_for
    if result is not None:
        record["result"] = result
    return record


def fixture_input():
    return dict(requestId="fixture", submissionId="fixture", content="fixture", acceptedAt=0, deadlineAt=1)


def is_encoded_change(key, value):
    if key.startswith("request:") and value.get("resultBody"):
        result = value.get("result", {})
        return "text" not in result and "blocks" not in result and "toolCalls" not in result
    if key.startswith("message:") and value.get("responseRef"):
        return "content" not in value and "blocks" not in value and "toolCalls" not in value
    if key.startswith("call:") and value.get("responseRef"):
        return "rawArguments" not in value
    if key.startswith("conversation:"):
        terminal = value.get("turn", {}).get("terminal")
        return bool(terminal and terminal.get("responseRef") and "text" not in terminal)
    if key.startswith("input:"):
        terminal = value.get("terminal")
        return bool(terminal and terminal.get("responseRef") and "output" not in terminal)
    return False
