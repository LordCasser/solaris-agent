"""A two-key arguments marker with a bad field is damaged persisted data.

prepare rejects this shape before a call is admitted, so reading it back
as inline text would hide corruption. An extra key is not a marker.
"""

import hashlib
import json
import tempfile
import unittest
from pathlib import Path
from unittest import mock

from solaris_agent.core.tool import evidence
from solaris_agent.errors import ServiceError

_REF = "ab" * 32
_SAFE_MAX = 2**53 - 1


def _marker(ref, size, **extra):
    payload = {"argumentsRef": ref, "bytes": size, **extra}
    return json.dumps(payload, separators=(",", ":"))


class ArgumentsMarkerShapeTests(unittest.TestCase):
    def _corrupt(self, raw, directory=None):
        with self.assertRaises(ServiceError) as raised:
            evidence.original_arguments(directory or Path("unused"), raw)
        self.assertEqual(
            (raised.exception.code, raised.exception.status),
            ("corrupt-session", 503))

    def test_bad_field_types_are_corrupt_and_do_not_read(self):
        """Either illegal field is corrupt-session before any artifact read."""
        samples = (
            _marker(1, 3),
            _marker(None, 3),
            _marker(_REF, "3"),
            _marker(_REF, -1),
            _marker(_REF, True),
            _marker(_REF, 1.0),
            _marker(_REF, _SAFE_MAX + 1),
        )
        for raw in samples:
            with self.subTest(raw=raw):
                with mock.patch.object(
                        evidence, "read",
                        side_effect=AssertionError("read")):
                    self._corrupt(raw)

    def test_extra_key_stays_inline_text(self):
        """One extra key is not a marker, even if the other fields look legal."""
        raw = _marker(_REF, 3, extra=1)
        with mock.patch.object(
                evidence, "read", side_effect=AssertionError("read")):
            self.assertEqual(
                evidence.original_arguments(Path("unused"), raw), raw)

    def test_inline_text_is_unchanged(self):
        raw = json.dumps({"conversationIds": ["child"], "wait": True})
        self.assertEqual(evidence.original_arguments(Path("unused"), raw), raw)
        self.assertEqual(evidence.original_arguments(Path("unused"), "note"),
                         "note")

    def test_exact_marker_read_failures_stay_corrupt(self):
        """Missing, digest, length, and non-string payloads stay corrupt."""
        text = '{"conversationIds":["child"],"wait":true}'
        data = json.dumps(text).encode()
        digest = hashlib.sha256(data).hexdigest()
        with tempfile.TemporaryDirectory() as tmp:
            directory = Path(tmp)
            self._corrupt(_marker(digest, len(data)), directory)

            path = directory / (digest + ".json")
            path.write_bytes(b"tampered")
            self._corrupt(_marker(digest, len(data)), directory)

            path.write_bytes(data)
            self._corrupt(_marker(digest, len(data) + 1), directory)

            payload = json.dumps({"not": "text"}).encode()
            other = hashlib.sha256(payload).hexdigest()
            (directory / (other + ".json")).write_bytes(payload)
            self._corrupt(_marker(other, len(payload)), directory)

            restored = evidence.original_arguments(
                directory, _marker(digest, len(data)))
            self.assertEqual(restored, text)

    def test_largest_safe_byte_count_still_reads(self):
        """2**53-1 is a safe integer, so a mismatch is a read failure."""
        data = json.dumps("ok").encode()
        digest = hashlib.sha256(data).hexdigest()
        with tempfile.TemporaryDirectory() as tmp:
            directory = Path(tmp)
            (directory / (digest + ".json")).write_bytes(data)
            seen = []
            real = evidence.read

            def spy(folder, ref):
                seen.append(ref)
                return real(folder, ref)

            with mock.patch.object(evidence, "read", spy):
                self._corrupt(_marker(digest, _SAFE_MAX), directory)
            self.assertEqual(seen, [digest])
