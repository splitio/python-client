"""Filesystem helpers and the writer lock used by the disk storage."""
import os
import sys

import pytest

from splitio.large_segments.local import fs
from splitio.large_segments.local.lock import WriterLock


# ---- names -----------------------------------------------------------------------------------------------------

def test_segment_dirname_is_safe_and_unique_per_exact_name():
    name = fs.segment_dirname('My Segment/../x')
    assert '/' not in name and ' ' not in name and '..' not in name
    assert fs.segment_dirname('a b') != fs.segment_dirname('a_b')           # same sanitized text, different hash
    assert fs.segment_dirname('a b') == fs.segment_dirname('a b')
    assert len(fs.segment_dirname('x' * 500)) == 64 + 1 + 12


def test_generation_dirname():
    assert fs.generation_dirname(1798490290557, 2) == '1798490290557-2'


# ---- json ------------------------------------------------------------------------------------------------------

def test_atomic_write_and_read_json_roundtrip(tmp_path):
    path = str(tmp_path / 'doc.json')
    fs.atomic_write_json(path, {'b': 1, 'a': [1, 2]})
    assert fs.read_json(path) == {'a': [1, 2], 'b': 1}
    assert not os.path.exists(path + '.tmp')
    fs.atomic_write_json(path, {'seq': 2})
    assert fs.read_json(path) == {'seq': 2}


def test_read_json_missing_is_none_and_garbage_is_value_error(tmp_path):
    assert fs.read_json(str(tmp_path / 'missing.json')) is None
    bad = tmp_path / 'bad.json'
    bad.write_bytes(b'{nope')
    with pytest.raises(ValueError):
        fs.read_json(str(bad))
    binary = tmp_path / 'binary.json'
    binary.write_bytes(b'\xff\xfe\x00')
    with pytest.raises(ValueError):
        fs.read_json(str(binary))
    with pytest.raises(ValueError):
        fs.read_json(str(tmp_path))                                           # a directory: OSError -> ValueError


# ---- sizes and paths -------------------------------------------------------------------------------------------

def test_tree_size_and_free_bytes(tmp_path):
    (tmp_path / 'a').write_bytes(b'x' * 10)
    (tmp_path / 'sub').mkdir()
    (tmp_path / 'sub' / 'b').write_bytes(b'y' * 5)
    assert fs.tree_size(str(tmp_path)) == 15
    assert fs.tree_size(str(tmp_path / 'nope')) == 0
    assert fs.free_bytes(str(tmp_path)) > 0


def test_fsync_dir_and_rmtree(tmp_path):
    fs.fsync_dir(str(tmp_path))
    (tmp_path / 'd').mkdir()
    fs.rmtree(str(tmp_path / 'd'))
    assert not (tmp_path / 'd').exists()
    with pytest.raises(OSError):
        fs.rmtree(str(tmp_path / 'd'))


def test_nearest_existing(tmp_path):
    assert fs.nearest_existing(str(tmp_path / 'a' / 'b')) == str(tmp_path.resolve()) or \
        fs.nearest_existing(str(tmp_path / 'a' / 'b')) == str(tmp_path)
    assert fs.nearest_existing(str(tmp_path)) == str(tmp_path)


def test_filesystem_type_accepts_the_local_temp_dir(tmp_path):
    supported, description = fs.filesystem_type(str(tmp_path / 'not' / 'yet'))
    assert supported, description


def test_filesystem_type_on_unknown_platform(tmp_path, monkeypatch):
    monkeypatch.setattr(sys, 'platform', 'plan9')
    assert fs.filesystem_type(str(tmp_path)) == (True, 'unknown platform')


def _mountinfo(monkeypatch, content):
    import builtins
    import io
    real_open = builtins.open

    def fake_open(path, *args, **kwargs):
        if path == '/proc/self/mountinfo':
            if content is None:
                raise OSError('no procfs')
            return io.StringIO(content)
        return real_open(path, *args, **kwargs)
    monkeypatch.setattr(builtins, 'open', fake_open)


@pytest.mark.parametrize('fstype, supported', [
    ('ext4', True), ('xfs', True), ('overlay', True), ('nfs4', False), ('cifs', False),
    ('fuse.sshfs', False), ('fuse', False),
])
def test_linux_filesystem_types(monkeypatch, fstype, supported):
    mountinfo = ('20 1 8:1 / / rw - ext4 /dev/sda1 rw\n'
                 '30 20 0:25 / /data rw - %s server:/export rw\n'
                 'broken line without separator\n'
                 '31 20 0:26 / /sp\\040ace rw - tmpfs tmpfs rw\n' % fstype)
    _mountinfo(monkeypatch, mountinfo)
    assert fs._linux_type('/data/segments') == (supported, fstype)
    assert fs._linux_type('/elsewhere') == (True, 'ext4')


def test_linux_filesystem_type_unknown_cases(monkeypatch):
    _mountinfo(monkeypatch, '30 20 0:25 / /data rw - nfs server:/export rw\n')
    assert fs._linux_type('/other') == (True, 'unknown')
    _mountinfo(monkeypatch, None)
    supported, description = fs._linux_type('/data')
    assert supported and description.startswith('unknown')


def test_filesystem_type_dispatches_per_platform(tmp_path, monkeypatch):
    calls = []
    monkeypatch.setattr(fs, '_linux_type', lambda path: calls.append('linux') or (True, 'x'))
    monkeypatch.setattr(fs, '_darwin_type', lambda path: calls.append('darwin') or (True, 'x'))
    monkeypatch.setattr(fs, '_windows_type', lambda path: calls.append('win32') or (True, 'x'))
    for platform in ('linux', 'darwin', 'win32'):
        monkeypatch.setattr(sys, 'platform', platform)
        fs.filesystem_type(str(tmp_path))
    assert calls == ['linux', 'darwin', 'win32']


@pytest.mark.skipif(sys.platform != 'darwin', reason='uses the macOS statfs')
def test_darwin_filesystem_type_reads_statfs(tmp_path):
    supported, name = fs._darwin_type(str(tmp_path))
    assert supported and name
    assert fs._darwin_type('/definitely/not/here')[1].startswith('unknown')


# ---- writer lock -----------------------------------------------------------------------------------------------

def test_lock_is_exclusive_and_released_on_release(tmp_path):
    path = str(tmp_path / 'LOCK')
    first, second = WriterLock(path), WriterLock(path)
    assert first.try_acquire() and first.held
    assert first.try_acquire()                                              # idempotent
    assert not second.try_acquire() and not second.held
    first.release()
    assert not first.held
    assert second.try_acquire()
    second.release()
    second.release()                                                        # idempotent


def test_still_held_detects_a_deleted_or_replaced_file(tmp_path):
    path = str(tmp_path / 'LOCK')
    lock = WriterLock(path)
    assert not lock.still_held()                                            # nothing acquired
    lock.try_acquire()
    assert lock.still_held()
    os.remove(path)
    assert not lock.still_held()                                            # deleted
    open(path, 'w').close()
    assert not lock.still_held()                                            # replaced by another inode
    lock.release()


def test_forked_child_drops_the_descriptor_without_unlocking(tmp_path):
    path = str(tmp_path / 'LOCK')
    parent = WriterLock(path)
    parent.try_acquire()
    assert not parent.abandon_if_forked()                                   # same pid: nothing to abandon
    fd = parent._fd
    parent._pid = -1                                                        # pretend we are the child
    assert not parent.held
    assert parent.abandon_if_forked() and parent._fd is None
    parent._fd, parent._pid = fd, os.getpid()                              # restore to clean up
    assert WriterLock(path).try_acquire() is False                          # the lock was never released
    parent.release()


def test_release_in_a_forked_child_does_not_unlock(tmp_path):
    path = str(tmp_path / 'LOCK')
    lock = WriterLock(path)
    lock.try_acquire()
    fd = lock._fd
    lock._pid = -1
    lock.release()                                                          # child: forget, don't unlock
    assert lock._fd is None
    assert WriterLock(path).try_acquire() is False
    os.close(fd)
