"""Every code the protocol layer raises has one public retry verdict.

`core.surface.views.model_retryable` owns the public `retryable` table and
`llm.chat_completions` owns the classification of one model request, and the
two are written in different modules. A new `ModelError` code can therefore
reach a failed terminal while the public surface silently withholds
`retryable` — which is what happened to the protocol codes this table now
carries: `incomplete-stream` (a started stream ended before any result, so
the same request is worth one more send), `protocol-closed`, `invalid-usage`
and `unsupported-finish-reason`.

This test derives the protocol layer's own verdicts instead of restating
them: `_TOKEN_CLASSES` classifies wire tokens, and a source scan collects
every literal `ModelError(...)` in the package, including the
`_response_error` branches that never came from a token. Every collected code
must answer the same boolean publicly and none may answer None. A code that
is genuinely not a verdict on the model request belongs in `_NOT_DERIVED`
with its reason, so leaving it out is a recorded decision rather than an
omission.
"""

import ast
import unittest
from pathlib import Path

import solaris_agent.llm
from solaris_agent.core.surface.views import model_retryable
from solaris_agent.llm.chat_completions import _TOKEN_CLASSES

LLM_DIR = Path(solaris_agent.llm.__file__).resolve().parent

# Protocol codes this surface deliberately does not classify, each with the
# reason it is not a verdict on the model request. Empty on purpose: every
# code the protocol layer raises today is such a verdict, so every one of
# them has a public classification.
_NOT_DERIVED: dict[str, str] = {}


def literal_raises(path):
    """Yield `(line, code, retryable)` for each literal `ModelError` call."""
    tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
    for node in ast.walk(tree):
        if not isinstance(node, ast.Call):
            continue
        function = node.func
        name = (function.id if isinstance(function, ast.Name)
                else getattr(function, "attr", None))
        if name != "ModelError":
            continue
        code = node.args[0] if node.args else None
        retryable = node.args[1] if len(node.args) > 1 else None
        for keyword in node.keywords:
            if keyword.arg == "code":
                code = keyword.value
            elif keyword.arg == "retryable":
                retryable = keyword.value
        # `ModelError(*placed)`: code and verdict come from `_TOKEN_CLASSES`,
        # which this test reads directly.
        if not (isinstance(code, ast.Constant)
                and isinstance(code.value, str)):
            continue
        yield node.lineno, code.value, (
            False if retryable is None else ast.literal_eval(retryable))


class RetryTableCoverageTests(unittest.TestCase):
    """The public table answers for every code the protocol layer raises."""

    def protocol_verdicts(self) -> dict[str, bool]:
        """`code -> retryable`, as the protocol layer itself classifies it."""
        verdicts: dict[str, bool] = {}

        def place(code, retryable, where):
            seen = verdicts.setdefault(code, retryable)
            self.assertIs(seen, retryable,
                          f"{code} is classified both {seen} and {retryable} "
                          f"at {where}")

        for _tokens, code, retryable in _TOKEN_CLASSES:
            place(code, retryable, "the token table")
        modules = sorted(LLM_DIR.glob("*.py"))
        for path in modules:
            for line, code, retryable in literal_raises(path):
                place(code, retryable, f"{path.name}:{line}")
        # A scan that stopped seeing the package must fail here rather than
        # report "no drift"; `incomplete-stream` is raised by a literal call
        # only, so it proves the source half contributed.
        self.assertTrue(modules, str(LLM_DIR))
        self.assertIn("incomplete-stream", verdicts)
        return verdicts

    def test_every_protocol_code_gets_the_same_public_verdict(self):
        verdicts = self.protocol_verdicts()
        for code, retryable in sorted(verdicts.items()):
            if code in _NOT_DERIVED:
                continue
            with self.subTest(code=code):
                self.assertIs(model_retryable(code), retryable,
                              f"{code}: the protocol layer says {retryable}")

    def test_the_undelivered_list_holds_only_real_exemptions(self):
        verdicts = self.protocol_verdicts()
        for code, reason in _NOT_DERIVED.items():
            with self.subTest(code=code):
                self.assertTrue(reason, f"{code} needs a stated reason")
                self.assertIn(code, verdicts,
                              f"{code} is never raised by the protocol layer")
                self.assertIsNone(model_retryable(code),
                                  f"{code} is derived; drop the exemption")


if __name__ == "__main__":
    unittest.main()
