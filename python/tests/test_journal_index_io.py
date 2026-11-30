"""Binary window reads and sidecar publish on POSIX and Windows-shaped I/O."""

import errno
import os
import sys
import tempfile
import types
import unittest
from pathlib import Path
from unittest import mock

from solaris_agent.errors import ServiceError
from solaris_agent.storage import journal_index, lock as storage_lock, response as storage_response


class JournalIndexIoTests(unittest.TestCase):
    def test_read_region_uses_seek_when_pread_is_absent(self):
        payload = b"alpha\nbeta\r\ngamma\n"
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "session.jsonl"
            path.write_bytes(payload)
            with mock.patch.object(journal_index.os, "pread", None, create=True):
                window = journal_index.read_region(path, 6, 16)
        self.assertEqual(window, payload[6:16])

    def test_short_reads_are_joined_and_oserror_is_none(self):
        payload = b"0123456789"
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "session.jsonl"
            path.write_bytes(payload)

            def short(_fd, length, offset):
                if length <= 0:
                    return b""
                return payload[offset:offset + 1]

            with mock.patch.object(journal_index, "_positioned_read", short):
                self.assertEqual(journal_index.read_region(path, 2, 7), b"23456")

            def fail(_fd, _length, _offset):
                raise OSError("read")

            with mock.patch.object(journal_index, "_positioned_read", fail):
                self.assertIsNone(journal_index.read_region(path, 0, 4))

    def test_publish_keeps_previous_manifest_when_replace_fails(self):
        first = {"indexVersion": 1, "marker": "kept"}
        second = {"indexVersion": 1, "marker": "next"}
        with tempfile.TemporaryDirectory() as directory:
            journal_index.publish_manifest_file(directory, first)
            target = Path(directory) / "manifest.json"
            before = target.read_bytes()

            def fail_replace(*_args, **_kwargs):
                raise OSError("replace")

            with mock.patch.object(journal_index.os, "replace", fail_replace):
                with self.assertRaises(OSError):
                    journal_index.publish_manifest_file(directory, second)
            self.assertEqual(target.read_bytes(), before)
            self.assertTrue((Path(directory) / "manifest.json.tmp").is_file())

    def test_generation_is_exclusive_binary_and_directory_sync_follows_os(self):
        blob = b"idx\r\n\x00"
        with tempfile.TemporaryDirectory() as directory:
            opens = []
            real_open = os.open

            def watch(path, flags, *args, **kwargs):
                opens.append((path, flags))
                return real_open(path, flags, *args, **kwargs)

            with mock.patch.object(journal_index.os, "open", watch):
                journal_index.write_generation_file(directory, "abc", blob)
            stored = (Path(directory) / "g" / "abc.idx").read_bytes()
            self.assertEqual(stored, blob)
            file_flags = [flags for path, flags in opens if str(path).endswith(".idx")]
            self.assertTrue(file_flags)
            self.assertTrue(file_flags[0] & os.O_EXCL)
            binary = getattr(os, "O_BINARY", 0)
            self.assertEqual(file_flags[0] & binary, binary)
            directory_opens = [path for path, _flags in opens if str(path).endswith("/g") or str(path).endswith("\\g")]
            if os.name == "nt":
                self.assertEqual(directory_opens, [])
            else:
                self.assertTrue(directory_opens)

            journal_index.write_generation_file(directory, "abc", b"other")
            self.assertEqual((Path(directory) / "g" / "abc.idx").read_bytes(), blob)

            with mock.patch.object(journal_index.os, "name", "nt"):
                directory_sync = mock.Mock()
                with mock.patch.object(journal_index.os, "open", directory_sync):
                    journal_index._fsync_directory(os.path.join(directory, "g"))
                directory_sync.assert_not_called()

    def test_windows_volume_lock_crt_acquire_contention_and_unlock(self):
        calls = []
        fake_msvcrt = types.SimpleNamespace(LK_NBLCK=2, LK_UNLCK=0)

        def fake_locking(fd, mode, nbytes):
            calls.append((mode, nbytes))
            if mode == fake_msvcrt.LK_NBLCK and len([c for c in calls if c[0] == 2]) > 1:
                raise OSError(errno.EACCES, "busy")

        fake_msvcrt.locking = fake_locking
        with tempfile.TemporaryDirectory() as directory:
            with (
                mock.patch.object(storage_lock, "_WINDOWS", True),
                mock.patch.dict(sys.modules, {"msvcrt": fake_msvcrt}),
            ):
                vl = storage_lock.VolumeLock(Path(directory))
                with self.assertRaises(ServiceError) as ctx:
                    storage_lock.VolumeLock(Path(directory))
                self.assertEqual(ctx.exception.code, "volume-already-open")
                self.assertEqual(ctx.exception.status, 409)
                vl.close()
        self.assertIn((fake_msvcrt.LK_NBLCK, 1), calls)
        self.assertIn((fake_msvcrt.LK_UNLCK, 1), calls)

    def test_windows_response_body_skips_dir_and_readonly_fsync(self):
        with tempfile.TemporaryDirectory() as directory:
            journal_path = Path(directory) / "session.jsonl"
            body = b'{"text":"' + (b"x" * 9000) + b'"}'
            opened_dirs = []
            real_open = os.open

            def spy_open(path, flags, *args, **kwargs):
                if os.path.isdir(path):
                    opened_dirs.append(str(path))
                return real_open(path, flags, *args, **kwargs)

            with (
                mock.patch.object(storage_response, "_WINDOWS", True),
                mock.patch.object(storage_response.os, "open", spy_open),
            ):
                first = storage_response._write_body(journal_path, body)
                fsync_spy = mock.Mock()
                with mock.patch.object(storage_response.os, "fsync", fsync_spy):
                    second = storage_response._write_body(journal_path, body)
                fsync_spy.assert_not_called()
            self.assertEqual(opened_dirs, [])
            self.assertEqual(first, second)
            self.assertEqual(first["bytes"], len(body))


if __name__ == "__main__":
    unittest.main()
