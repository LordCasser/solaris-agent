"""Volume lock: public assembly, live process, and a non-native stub."""

import errno
import os
import subprocess
import sys
import tempfile
import textwrap
import threading
import unittest
from pathlib import Path

from solaris_agent import ServiceError
from solaris_agent.storage.lock import VolumeLock

from .fakes import FakeProtocol, make_server

_CHILD = textwrap.dedent(
    """
    import time
    from solaris_agent import create_agent_server, define_generation_channel

    channel = define_generation_channel(
        name="gen", version="1", model="prov/text",
        instructions="Answer briefly.")
    server = create_agent_server(
        data_dir=__import__("pathlib").Path(sys_data),
        channels=[channel],
        providers=[{
            "id": "prov", "type": "chat-completions",
            "baseUrl": "https://example.invalid/v1",
            "auth": {"scheme": "bearer", "credentialRef": "key"},
            "models": [{"id": "text", "contextTokens": 8192,
                        "maxOutputTokens": 512}],
        }],
        authorize=lambda _access: True,
        resolve_credential=lambda _ref: "secret",
        protocol=None)
    print("ready", flush=True)
    while True:
        time.sleep(0.2)
    """
)


class VolumeLockTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self._temp = tempfile.TemporaryDirectory(prefix="solaris-lock-")
        self.data_dir = Path(self._temp.name)

    async def asyncTearDown(self):
        self._temp.cleanup()

    async def test_second_server_conflicts_until_close(self):
        first = make_server(self.data_dir, FakeProtocol())
        with self.assertRaises(ServiceError) as raised:
            make_server(self.data_dir, FakeProtocol())
        self.assertEqual(raised.exception.code, "volume-already-open")
        self.assertEqual(raised.exception.status, 409)
        self.assertEqual(raised.exception.details,
                         {"constraint": "storage-owner"})
        await first.close()
        second = make_server(self.data_dir, FakeProtocol())
        await second.close()
        self.assertTrue((self.data_dir / ".solaris-agent.lock").is_file())

    def test_unopenable_directory_is_storage_failure(self):
        missing = self.data_dir / "missing"
        with self.assertRaises(ServiceError) as raised:
            VolumeLock(missing)
        self.assertEqual(raised.exception.code, "storage-failed")
        self.assertEqual(raised.exception.status, 503)

    async def test_live_holder_rejects_until_killed(self):
        source = "import sys\nsys_data = sys.argv[1]\n" + _CHILD
        child = subprocess.Popen(
            [sys.executable, "-c", source, str(self.data_dir)],
            stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
        try:
            ready = _read_ready(child)
            self.assertEqual(ready, "ready")
            with self.assertRaises(ServiceError) as raised:
                make_server(self.data_dir, FakeProtocol())
            self.assertEqual(raised.exception.code, "volume-already-open")
            self.assertEqual(raised.exception.status, 409)
        finally:
            if child.poll() is None:
                child.kill()
            child.wait(timeout=10)
            child.stdout.close()
            child.stderr.close()
        reopened = make_server(self.data_dir, FakeProtocol())
        await reopened.close()

    def test_missing_fcntl_is_storage_failure_and_releases(self):
        if os.name == "nt":
            self.skipTest("POSIX import path")
        import builtins
        saved = sys.modules.pop("fcntl", None)
        real = builtins.__import__

        def guarded(name, globals=None, locals=None, fromlist=(), level=0):
            if name == "fcntl":
                raise ImportError(name)
            return real(name, globals, locals, fromlist, level)

        builtins.__import__ = guarded
        try:
            with self.assertRaises(ServiceError) as raised:
                VolumeLock(self.data_dir)
            self.assertEqual(raised.exception.code, "storage-failed")
            self.assertEqual(raised.exception.status, 503)
        finally:
            builtins.__import__ = real
            if saved is not None:
                sys.modules["fcntl"] = saved
        recovered = VolumeLock(self.data_dir)
        recovered.close()


def _read_ready(child, timeout=5):
    """Bound the child's ready line so a broken lock cannot hang the test."""
    box = []

    def read():
        box.append(child.stdout.readline())

    thread = threading.Thread(target=read)
    thread.start()
    thread.join(timeout)
    if thread.is_alive():
        child.kill()
        thread.join(timeout)
        raise AssertionError("volume holder did not become ready")
    return box[0].strip() if box else ""


@unittest.skipIf(os.name == "nt", "POSIX host stubs the Windows lock")
class WindowsLockStubTests(unittest.TestCase):
    """msvcrt stand-in. It does not exercise the CRT or a real Windows kernel."""

    def setUp(self):
        self._temp = tempfile.TemporaryDirectory(prefix="solaris-lock-stub-")
        self.data_dir = Path(self._temp.name)
        import solaris_agent.storage.lock as lockmod
        self.lockmod = lockmod
        self._windows = lockmod._WINDOWS
        lockmod._WINDOWS = True
        self.msvcrt = _FakeMsvcrt()
        self._previous = sys.modules.get("msvcrt")
        sys.modules["msvcrt"] = self.msvcrt

    def tearDown(self):
        self.lockmod._WINDOWS = self._windows
        if self._previous is None:
            sys.modules.pop("msvcrt", None)
        else:
            sys.modules["msvcrt"] = self._previous
        self._temp.cleanup()

    def test_contention_and_other_io(self):
        self.msvcrt.busy = True
        with self.assertRaises(ServiceError) as busy:
            VolumeLock(self.data_dir)
        self.assertEqual(busy.exception.status, 409)
        self.assertEqual(self.msvcrt.calls[-1],
                         (self.msvcrt.LK_NBLCK, 1))

        self.msvcrt.busy = False
        self.msvcrt.fail = OSError(errno.EIO, "disk")
        with self.assertRaises(ServiceError) as failed:
            VolumeLock(self.data_dir)
        self.assertEqual(failed.exception.code, "storage-failed")
        self.assertEqual(failed.exception.status, 503)

    def test_close_unlocks_same_region(self):
        held = VolumeLock(self.data_dir)
        held.close()
        self.assertEqual(
            self.msvcrt.calls,
            [(self.msvcrt.LK_NBLCK, 1), (self.msvcrt.LK_UNLCK, 1)])
        again = VolumeLock(self.data_dir)
        again.close()

    def test_public_import_without_fcntl(self):
        probe = subprocess.run(
            [sys.executable, "-c", textwrap.dedent(
                """
                import builtins
                real = builtins.__import__

                def guarded(name, globals=None, locals=None, fromlist=(),
                            level=0):
                    if name == "fcntl":
                        raise ModuleNotFoundError(name)
                    return real(name, globals, locals, fromlist, level)

                builtins.__import__ = guarded
                import solaris_agent
                print("imported")
                """
            )],
            capture_output=True, text=True, check=False)
        self.assertEqual(probe.returncode, 0, probe.stderr)
        self.assertIn("imported", probe.stdout)


class _FakeMsvcrt:
    LK_NBLCK = 2
    LK_UNLCK = 0

    def __init__(self):
        self.calls = []
        self.busy = False
        self.fail = None

    def locking(self, fd, mode, nbytes):
        del fd
        self.calls.append((mode, nbytes))
        if self.fail is not None and mode == self.LK_NBLCK:
            raise self.fail
        if self.busy and mode == self.LK_NBLCK:
            raise OSError(errno.EACCES, "locked")


if __name__ == "__main__":
    unittest.main()
