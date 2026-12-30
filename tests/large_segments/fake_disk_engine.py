"""A tiny file-backed disk engine for exercising ``DiskLargeSegmentStorage`` without the sqlite / lmdb packages.

One file per generation (``keys.txt``: sorted keys, one per line). Failure injection: set ``fail_*`` to an
``EngineError`` and the matching call raises it.
"""
import os
import shutil

from splitio.large_segments.engine import (
    ApplyResult, BuildResult, EngineError, Handle, LargeSegmentDiskEngine, OP_ADD, OP_REMOVE, Reason,
    VerifyLevel, verify_corrupt, verify_ok,
)

DATA = 'keys.txt'


def _check(path, level):
    if not os.path.isfile(path):
        return verify_corrupt(Reason.MISSING, 'no %s' % DATA)
    with open(path, 'rb') as stream:
        content = stream.read()
    if content.startswith(b'CORRUPT'):
        return verify_corrupt(Reason.IO, 'corrupted')
    if level is VerifyLevel.QUICK:
        return verify_ok(0)
    return verify_ok(len([line for line in content.split(b'\n') if line]))


class FakeHandle(Handle):
    def __init__(self, path, fail=None, on_close=None):
        with open(path, 'rb') as stream:
            self._keys = set(line for line in stream.read().split(b'\n') if line)
        self._path = path
        self._fail = fail
        self._on_close = on_close
        self.closed = False

    def verify(self, level):
        return _check(self._path, level)

    def contains(self, key):
        if self._fail is not None:
            raise self._fail
        return key.encode('utf-8') in self._keys

    def close(self):
        self.closed = True
        if self._on_close is not None:
            self._on_close()


class FakeDiskEngine(LargeSegmentDiskEngine):
    """Like LMDB, refuses to open (or verify by directory) a path this engine already has open (``single_open``)."""

    def __init__(self, name='fake', version=1, formats=(1,), single_open=True):
        self.single_open = single_open
        self._open_dirs = set()
        self._name = name
        self._version = version
        self._formats = list(formats)
        self.fail_build = None
        self.fail_apply = None
        self.fail_open = None
        self.read_error = None          # handles opened afterwards raise this from contains()
        self.opened = []

    def name(self):
        return self._name

    def version(self):
        return self._version

    def accepted_formats(self):
        return self._formats

    def build_from_snapshot(self, directory, lines):
        if self.fail_build is not None:
            raise self.fail_build
        keys, previous = [], None
        for line in lines:
            if not line or (previous is not None and line <= previous):
                raise EngineError(Reason.SNAPSHOT_INVALID, 'bad order or empty line')
            keys.append(line)
            previous = line
        self._write(directory, keys)
        return BuildResult(len(keys))

    def apply_delta(self, old_directory, new_directory, hops):
        if self.fail_apply is not None:
            raise self.fail_apply
        with open(os.path.join(old_directory, DATA), 'rb') as stream:
            keys = set(line for line in stream.read().split(b'\n') if line)
        before = len(keys)
        for hop in hops:
            for op, key in hop:
                if op == OP_ADD:
                    keys.add(key)
                elif op == OP_REMOVE:
                    keys.discard(key)
        self._write(new_directory, sorted(keys))
        return ApplyResult(len(keys) - before)

    def open(self, directory):
        if self.fail_open is not None:
            raise self.fail_open
        if self.single_open and directory in self._open_dirs:
            raise EngineError(Reason.IO, "'%s' is already open in this process" % directory)
        handle = FakeHandle(os.path.join(directory, DATA), self.read_error,
                            on_close=lambda: self._open_dirs.discard(directory))
        self._open_dirs.add(directory)
        self.opened.append(handle)
        return handle

    def verify(self, directory, level):
        if self.single_open and directory in self._open_dirs:
            return verify_corrupt(Reason.IO, "cannot open: '%s' is already open in this process" % directory)
        return _check(os.path.join(directory, DATA), level)

    @staticmethod
    def _write(directory, keys):
        os.makedirs(directory, exist_ok=True)
        with open(os.path.join(directory, DATA), 'wb') as stream:
            stream.write(b'\n'.join(keys) + (b'\n' if keys else b''))


def corrupt(generation_dir):
    """Make ``FakeDiskEngine.verify`` fail for this generation."""
    with open(os.path.join(generation_dir, DATA), 'wb') as stream:
        stream.write(b'CORRUPT')


def remove_dir(path):
    shutil.rmtree(path, ignore_errors=True)
