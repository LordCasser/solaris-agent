"""Successful tool facts require saved evidence, pairing and closing status."""

import unittest

from solaris_agent import ServiceError
from solaris_agent.core.surface.facts import tool_facts
from tests.test_fact_scope_projection import add_call, base, scope


class FactSuccessEvidenceTests(unittest.TestCase):
    def item(self, records):
        return tool_facts(records, 17, scope=scope())["items"][0]

    def test_successful_pair_without_evidence_is_unknown(self):
        for extra in ({}, {"evidence": None}):
            with self.subTest(extra=extra):
                records = base()
                add_call(records, "c", paired=True, **extra)
                self.assertEqual(self.item(records)["status"], "unknown")

    def test_valid_evidence_and_successful_pair_complete(self):
        evidence_values = [{"value": value} for value in
                           (None, False, 0, "", [], {}, {"answer": 42})]
        evidence_values.append({"artifactRef": "a" * 64, "bytes": 4})
        for evidence in evidence_values:
            with self.subTest(evidence=evidence):
                records = base()
                add_call(records, "c", paired=True, evidence=evidence)
                item = self.item(records)
                self.assertEqual(item["status"], "completed")
                self.assertEqual(item["evidence"]["ref"]["field"], "evidence")

    def test_evidence_requires_pairing_and_successful_close(self):
        for status, paired in (("succeeded", False), ("running", True)):
            with self.subTest(status=status, paired=paired):
                records = base()
                add_call(records, "c", status=status, paired=paired,
                         evidence={"value": None})
                self.assertEqual(self.item(records)["status"], "unknown")

    def test_receipt_marker_body_does_not_replace_saved_evidence(self):
        records = base()
        add_call(records, "c", paired=True)
        records["message:main:2"]["content"] = {
            "artifactRef": "a" * 64, "bytes": 4}
        self.assertEqual(self.item(records)["status"], "unknown")

    def test_malformed_evidence_remains_corrupt(self):
        for evidence in (False, {}, {"artifactRef": "a" * 64},
                         {"artifactRef": "bad", "bytes": 4},
                         {"artifactRef": "a" * 64, "bytes": False},
                         {"value": None, "extra": True}):
            with self.subTest(evidence=evidence):
                records = base()
                add_call(records, "c", paired=True, evidence=evidence)
                with self.assertRaises(ServiceError) as caught:
                    self.item(records)
                self.assertEqual((caught.exception.code, caught.exception.status),
                                 ("corrupt-session", 503))
