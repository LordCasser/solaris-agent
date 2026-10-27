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
