"""A real submit must name a missing Chat Completions transport.

The default protocol imports ``aiohttp`` only when it sends. Without that
extra the failure used to surface as ``internal-error`` and told the host
nothing about what to install. Blocking the import here is the package-level
stand-in for a wheel installed with no extras.
"""

import sys
import tempfile
import tomllib
import unittest
from pathlib import Path
from uuid import uuid4

from solaris_agent.llm import ChatCompletions

from .fakes import PRINCIPAL, make_server

_INSTALL = 'pip install "solaris-agent[aiohttp]"'
_DETAILS = {"capability": "chat-completions", "install": _INSTALL}
_PYPROJECT = Path(__file__).resolve().parents[1] / "pyproject.toml"


class MissingTransportDependencyTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self._temp = tempfile.TemporaryDirectory(prefix="solaris-aiohttp-")
        self.data_dir = Path(self._temp.name)
        self.server = None

    async def asyncTearDown(self):
        if self.server is not None:
            await self.server.close()
        self._temp.cleanup()

    async def test_a_real_submit_names_the_missing_extra(self):
        previous = sys.modules.get("aiohttp", _MISSING)
        sys.modules["aiohttp"] = None
        try:
            self.server = make_server(self.data_dir, ChatCompletions())
            session = self.server.create_session(
                channel="gen", session_id=str(uuid4()), principal=PRINCIPAL)
            submission = await session.submit(request_id="r1", content="hello")
            result = await submission.wait()
        finally:
            if previous is _MISSING:
                sys.modules.pop("aiohttp", None)
            else:
                sys.modules["aiohttp"] = previous
        self.assertEqual(result, {
            "status": "failed",
            "code": "unsupported-capability",
            "details": _DETAILS,
            "retryable": False,
        })

    def test_aiohttp_is_an_extra_and_not_a_runtime_dependency(self):
        project = tomllib.loads(_PYPROJECT.read_text(encoding="utf-8"))["project"]
        self.assertEqual(project["dependencies"], [])
        self.assertEqual(
            project["optional-dependencies"]["aiohttp"], ["aiohttp>=3.9"])


_MISSING = object()


if __name__ == "__main__":
    unittest.main()
