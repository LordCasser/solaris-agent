import json

import pytest

from solaris_agent.errors import ServiceError
from solaris_agent.journal import Journal


def row(seq, changes):
    return (json.dumps({"version": 1, "seq": seq, "changes": changes}, separators=(",", ":")) + "\n").encode()


def test_repairs_partial_tail_and_keeps_sequence(tmp_path):
    path = tmp_path / "nested" / "journal.jsonl"
    path.parent.mkdir()
    complete = row(1, [{"id": "a", "value": 1}])
    path.write_bytes(complete + b'{"version":1,"seq":2')

    journal = Journal(path)
    assert journal.records == {"a": 1}
    assert journal.seq == 1
    journal.repair_tail()
    assert path.read_bytes() == complete
    assert journal.commit([{"id": "b", "value": {"ok": True}}]) == 2
    assert journal.seq == 2
    journal.close()


def test_rejects_duplicate_ids_in_batch_and_nonconsecutive_sequence(tmp_path):
    path = tmp_path / "journal.jsonl"
    path.write_bytes(row(1, [{"id": "a", "value": 1}]) + row(3, []))
    with pytest.raises(ServiceError) as error:
        Journal(path)
    assert error.value.code == "corrupt-session"

    path.write_bytes(row(1, [{"id": "a", "value": 1}, {"id": "a", "value": 2}]))
    with pytest.raises(ServiceError, match="corrupt-session"):
        Journal(path)


def test_write_failure_faults_without_publishing_and_blocks_later_commits(tmp_path):
    journal = Journal(tmp_path / "journal.jsonl")
    journal.repair_tail()

    class BrokenWriter:
        def write(self, _data):
            raise OSError("simulated disk failure")

    journal._handle = BrokenWriter()
    with pytest.raises(ServiceError) as error:
        journal.commit([{"id": "lost", "value": 1}])
    assert error.value.code == "storage-failed"
    assert journal.faulted
    assert journal.seq == 0
    assert journal.records == {}
    with pytest.raises(ServiceError, match="storage-failed"):
        journal.commit([{"id": "later", "value": 2}])
    journal._handle = None
    journal.close()


def test_rejects_non_json_numbers_and_oversized_batch(tmp_path):
    journal = Journal(tmp_path / "journal.jsonl")
    journal.repair_tail()
    with pytest.raises(ServiceError, match="invalid-json"):
        journal.commit([{"id": "nan", "value": float("nan")}])
    with pytest.raises(ServiceError) as error:
        journal.commit([{"id": "large", "value": "x" * (1024 * 1024)}])
    assert error.value.code == "record-too-large"
    assert journal.seq == 0
    journal.close()
