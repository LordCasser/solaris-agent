"""Public progress declarations retain callbacks without evaluating them."""

import unittest

from solaris_agent import (ServiceError, define_loop_channel,
                           define_workflow_channel)


class ProgressDeclarationTests(unittest.TestCase):
    def test_optional_progress_is_retained_without_callback_execution(self):
        def trap(*args):
            self.fail("declaration must not execute callbacks")

        async def async_trap(checkpoint):
            self.fail("declaration must not execute async callbacks")

        for define in (define_workflow_channel, define_loop_channel):
            arguments = {
                "name": "flow", "version": "1",
                "execute": {"configurations": {
                    "probe": {"model": "prov/text", "instructions": "Probe."},
                }},
                "initial": trap, "advance": trap,
            }
            if define is define_loop_channel:
                arguments["interval_ms"] = 1000
            with self.subTest(kind=define.__name__, progress="omitted"):
                self.assertIsNone(define(**arguments).progress)
            for progress in (None, trap, async_trap):
                with self.subTest(kind=define.__name__, progress=progress):
                    self.assertIs(define(**arguments, progress=progress).progress,
                                  progress)

    def test_non_callable_progress_is_invalid_progress_400(self):
        for define in (define_workflow_channel, define_loop_channel):
            for progress in (False, 0, "progress", {}, []):
                with self.subTest(kind=define.__name__, progress=progress):
                    arguments = {
                        "name": "flow", "version": "1",
                        "execute": {"configurations": {
                            "probe": {"model": "prov/text",
                                      "instructions": "Probe."},
                        }},
                        "initial": lambda content: {},
                        "advance": lambda checkpoint, context: None,
                        "progress": progress,
                    }
                    if define is define_loop_channel:
                        arguments["interval_ms"] = 1000
                    with self.assertRaises(ServiceError) as raised:
                        define(**arguments)
                    self.assertEqual(raised.exception.code, "invalid-progress")
                    self.assertEqual(raised.exception.status, 400)
