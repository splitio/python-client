"""Filesystem helpers: durable writes, names, supported-filesystem check (local storage sec. 2.3, sec. 3, sec. 5.7)."""
import hashlib
import json
import os
import re
import shutil
import sys

_REJECTED_LINUX = {'nfs', 'nfs4', 'cifs', 'smb3', 'smbfs', 'ceph', 'glusterfs', 'lustre', 'afs', '9p'}


def segment_dirname(name):
    """``<sanitized name [A-Za-z0-9_-], truncated to 64>-<first 12 hex of SHA-256(exact name)>``."""
    safe = re.sub(r'[^A-Za-z0-9_-]', '_', name)[:64]
    return '%s-%s' % (safe, hashlib.sha256(name.encode('utf-8')).hexdigest()[:12])


def generation_dirname(cn, build):
    return '%d-%d' % (cn, build)


def fsync_dir(path):
    """fsync a directory so a rename inside it is durable (no-op on Windows)."""
    if sys.platform == 'win32':
        return
    fd = os.open(path, os.O_RDONLY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def atomic_write_json(path, document):
    """tmp -> fsync file -> rename -> fsync directory (local storage sec. 3)."""
    tmp = path + '.tmp'
    data = json.dumps(document, sort_keys=True).encode('utf-8')
    with open(tmp, 'wb') as handle:
        handle.write(data)
        handle.flush()
        os.fsync(handle.fileno())
    os.replace(tmp, path)
    fsync_dir(os.path.dirname(path))


def read_json(path):
    """Return the parsed document, None when the file is missing; raises ValueError when unreadable."""
    try:
        with open(path, 'rb') as handle:
            return json.loads(handle.read().decode('utf-8'))
    except FileNotFoundError:
        return None
    except (OSError, UnicodeDecodeError, ValueError) as exc:
        raise ValueError('unreadable %s: %s' % (path, exc)) from exc


def rmtree(path):
    shutil.rmtree(path, ignore_errors=False)


def free_bytes(path):
    stat = os.statvfs(path) if hasattr(os, 'statvfs') else None
    if stat is None:
        return shutil.disk_usage(path).free
    return stat.f_bavail * stat.f_frsize


def tree_size(path):
    total = 0
    for base, _, files in os.walk(path):
        for name in files:
            try:
                total += os.path.getsize(os.path.join(base, name))
            except OSError:
                pass
    return total


def nearest_existing(path):
    path = os.path.abspath(path)
    while not os.path.exists(path):
        parent = os.path.dirname(path)
        if parent == path:
            break
        path = parent
    return path


def filesystem_type(path):
    """Return ``(supported, description)`` for the mount holding ``path`` (or its nearest existing parent)."""
    path = nearest_existing(path)
    if sys.platform.startswith('linux'):
        return _linux_type(path)
    if sys.platform == 'darwin':
        return _darwin_type(path)
    if sys.platform == 'win32':
        return _windows_type(path)
    return True, 'unknown platform'


def _linux_type(path):
    best, best_len = None, -1
    try:
        with open('/proc/self/mountinfo') as mounts:
            for line in mounts:
                left, _, right = line.partition(' - ')
                fields = left.split()
                if len(fields) < 5 or not right:
                    continue
                mount = fields[4].replace('\\040', ' ')
                if (path == mount or path.startswith(mount.rstrip('/') + '/')) and len(mount) > best_len:
                    best, best_len = right.split()[0], len(mount)
    except OSError:
        return True, 'unknown (/proc/self/mountinfo unreadable)'
    if best is None:
        return True, 'unknown'
    if best in _REJECTED_LINUX or best.startswith('fuse.') or best == 'fuse':
        return False, best
    return True, best


def _darwin_type(path):
    import ctypes
    import ctypes.util
    libc = ctypes.CDLL(ctypes.util.find_library('c'), use_errno=True)

    class Statfs(ctypes.Structure):  # struct statfs (64-bit inode variant), only the fields we need
        _fields_ = [('f_bsize', ctypes.c_uint32), ('f_iosize', ctypes.c_int32), ('f_blocks', ctypes.c_uint64),
                    ('f_bfree', ctypes.c_uint64), ('f_bavail', ctypes.c_uint64), ('f_files', ctypes.c_uint64),
                    ('f_ffree', ctypes.c_uint64), ('f_fsid', ctypes.c_int32 * 2), ('f_owner', ctypes.c_uint32),
                    ('f_type', ctypes.c_uint32), ('f_flags', ctypes.c_uint32), ('f_fssubtype', ctypes.c_uint32),
                    ('f_fstypename', ctypes.c_char * 16), ('f_mntonname', ctypes.c_char * 1024),
                    ('f_mntfromname', ctypes.c_char * 1024), ('f_reserved', ctypes.c_uint32 * 8)]

    buf = Statfs()
    if libc.statfs(path.encode('utf-8'), ctypes.byref(buf)) != 0:
        return True, 'unknown (statfs failed)'
    MNT_LOCAL = 0x00001000
    name = buf.f_fstypename.decode('ascii', 'replace')
    return bool(buf.f_flags & MNT_LOCAL), name


def _windows_type(path):
    import ctypes
    if path.startswith('\\\\'):
        return False, 'UNC'
    drive = os.path.splitdrive(os.path.abspath(path))[0] + '\\'
    DRIVE_REMOTE = 4
    kind = ctypes.windll.kernel32.GetDriveTypeW(drive)
    return kind != DRIVE_REMOTE, 'drive type %d' % kind
