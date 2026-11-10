import asyncio
import json

import pytest

from solaris_agent.errors import ServiceError
from solaris_agent.core.storage.journal import Journal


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
    assert path.read_bytes() == complete + b'{"version":1,"seq":2'
    asyncio.run(journal.arepair_tail())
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
    asyncio.run(journal.arepair_tail())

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
    asyncio.run(journal.arepair_tail())
    with pytest.raises(ServiceError, match="invalid-json"):
        journal.commit([{"id": "nan", "value": float("nan")}])
    with pytest.raises(ServiceError) as error:
        journal.commit([{"id": "large", "value": "x" * (1024 * 1024)}])
    assert error.value.code == "record-too-large"
    assert journal.seq == 0
    journal.close()


@pytest.mark.parametrize("failure", ["short", "error", "zero"])
def test_partial_writes_finish_or_fault_without_publication(tmp_path, failure):
    path = tmp_path / "journal.jsonl"
    journal = Journal(path)
    asyncio.run(journal.arepair_tail())
    handle = journal._handle

    class PartialWriter:
        count = 0

        def write(self, data):
            self.count += 1
            if self.count > 1 and failure != "short":
                if failure == "error":
                    raise OSError("partial write")
                return 0
            return handle.write(data[:7])

    journal._handle = PartialWriter()
    try:
        if failure == "short":
            assert journal.commit([{"id": "saved", "value": 1}]) == 1
            assert Journal(path).records == {"saved": 1}
        else:
            with pytest.raises(ServiceError, match="storage-failed"):
                journal.commit([{"id": "lost", "value": 1}])
            assert journal.faulted
            assert journal.records == {}
            assert journal.seq == 0
            with pytest.raises(ServiceError, match="storage-failed"):
                journal.commit([{"id": "later", "value": 2}])
            assert Journal(path).records == {}
    finally:
        journal._handle = handle
        journal.close()
