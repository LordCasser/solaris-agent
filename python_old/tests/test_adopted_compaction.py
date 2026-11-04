"""Compaction can adopt once; adopted source records stay unchanged."""
from copy import deepcopy

import pytest

from journal_fixtures import request_record
from solaris_agent.core import _validate
from solaris_agent.errors import ServiceError
from solaris_agent.core.context import read_payload
from solaris_agent.core.storage.journal import Journal
from test_frozen_sources import journal, nohead_records


def test_adopted_nohead_summary_source_cannot_change(journal):
    records = nohead_records()
    records["request:second-summary"] = request_record("second-summary", {"history": {"id": "h", "count": 1}}, submission="original-submission", purpose="summary", summary_for="source", result={"text": "later summary"})
    journal.commit([dict(id=key, value=value) for key, value in records.items()])
    payload = records["request:frozen"]["payload"]
    snapshot, seq, saved = journal.records.copy(), journal.seq, journal.path.read_bytes()
    before = read_payload(snapshot, payload)
    with pytest.raises(ServiceError, match="corrupt-session"):
        journal.commit([dict(id="compaction:span", value={**records["compaction:span"], "summary": "second-summary"})])
    assert journal.seq == seq and journal.path.read_bytes() == saved and not journal.faulted
    assert read_payload(journal.records, payload) == read_payload(snapshot, payload) == before
    assert read_payload(Journal(journal.path, _validate).records, payload) == before


def test_adopted_span_number_cannot_be_replaced_with_boolean(journal):
    records = nohead_records()
    journal.commit([dict(id=key, value=value) for key, value in records.items()])
    with pytest.raises(ServiceError, match="corrupt-session"):
        journal.commit([dict(id="compaction:span", value={**records["compaction:span"], "from": False})])


@pytest.mark.parametrize("adopted", [False, True], ids=["candidate", "adopted"])
@pytest.mark.parametrize("field", ["source", "summary", "historyId", "from", "to", "previous", "extension"])
def test_compaction_base_cannot_change_during_or_after_adoption(journal, adopted, field):
    records = nohead_records()
    span = {**records["compaction:span"], "source": "original-source", "previous": None, "extension": {"count": 0}}
    if not adopted:
        span.pop("replacement")
        records.pop("request:frozen")
    records["compaction:span"] = span
    records["request:second-summary"] = request_record("second-summary", {"history": {"id": "h", "count": 1}}, submission="original-submission", purpose="summary", summary_for="source", result={"text": "later summary"})
    journal.commit([dict(id=key, value=value) for key, value in records.items()])
    changed = {**span, "replacement": "frozen"}
    changed[field] = {"source": "changed", "summary": "second-summary", "historyId": "other", "from": False,
                      "to": 2, "previous": "other", "extension": {"count": False}}[field]
    saved, seq, snapshot = journal.path.read_bytes(), journal.seq, journal.records.copy()
    with pytest.raises(ServiceError, match="corrupt-session"):
        journal.commit([dict(id="compaction:span", value=changed)])
    assert journal.seq == seq and not journal.faulted
    assert journal.path.read_bytes() == saved and journal.records.root is snapshot.root
    assert dict(Journal(journal.path, _validate).records) == dict(snapshot)


@pytest.mark.parametrize("initial_marker", ["absent", "null"])
def test_candidate_can_adopt_once_and_repeat_same_value(journal, initial_marker):
    records = nohead_records()
    request = records.pop("request:frozen")
    span = {**records["compaction:span"], "source": "source", "extension": {"retained": True}}
    span.pop("replacement")
    if initial_marker == "null":
        span["replacement"] = None
    records["compaction:span"] = span
    journal.commit([dict(id=key, value=value) for key, value in records.items()])
    journal.commit([dict(id="compaction:span", value=deepcopy(span))])
    adopted = {**span, "replacement": "frozen"}
    journal.commit([dict(id="compaction:span", value=adopted), dict(id="request:frozen", value=request)])
    projected = read_payload(journal.records, request["payload"])
    journal.commit([dict(id="compaction:span", value=deepcopy(adopted))])
    assert read_payload(Journal(journal.path, _validate).records, request["payload"]) == projected
    for marker in (None, False, "other"):
        with pytest.raises(ServiceError, match="corrupt-session"):
            journal.commit([dict(id="compaction:span", value={**adopted, "replacement": marker})])


def test_cold_replay_rejects_summary_rebinding_even_if_a_later_line_restores_it(journal):
    import json
    records = nohead_records()
    records["request:second-summary"] = request_record("second-summary", {"history": {"id": "h", "count": 1}}, submission="original-submission", purpose="summary", summary_for="source", result={"text": "later summary"})
    journal.commit([dict(id=key, value=value) for key, value in records.items()])
    with journal.path.open("ab") as handle:
        for offset, span in enumerate(({**records["compaction:span"], "summary": "second-summary"}, records["compaction:span"]), 1):
            handle.write((json.dumps(dict(version=1, seq=journal.seq+offset, changes=[dict(id="compaction:span", value=span)]))+"\n").encode())
    with pytest.raises(ServiceError, match="corrupt-session"):
        Journal(journal.path, _validate)
