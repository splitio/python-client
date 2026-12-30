"""Writer lock on ``<root>/LOCK`` (local storage sec. 6.2). Kernel-released on process death; never deleted."""
import os
import sys

if sys.platform == 'win32':  # pragma: no cover
    import msvcrt
else:
    import fcntl


class WriterLock(object):
    """Non-blocking exclusive lock. Remembers the PID that took it so a forked child never reuses it (sec. 6.2)."""

    def __init__(self, path):
        self._path = path
        self._fd = None
        self._pid = None

    def try_acquire(self):
        """Open (creating if missing) and try the lock. True when this process is now the writer."""
        self.abandon_if_forked()
        if self._fd is not None:
            return True
        fd = os.open(self._path, os.O_RDWR | os.O_CREAT, 0o600)
        try:
            self._lock(fd)
        except OSError:
            os.close(fd)
            return False
        self._fd, self._pid = fd, os.getpid()
        return True

    def abandon_if_forked(self):
        """In a forked child, drop the inherited descriptor WITHOUT unlocking (that would free the parent's lock)."""
        if self._fd is not None and self._pid != os.getpid():
            self._fd = None
            self._pid = None
            return True
        return False

    def still_held(self):
        """False when the file at the path is no longer the one we hold locked (deleted / replaced, sec. 6.2)."""
        if self._fd is None:
            return False
        try:
            held, current = os.fstat(self._fd), os.stat(self._path)
        except OSError:
            return False
        return (held.st_dev, held.st_ino) == (current.st_dev, current.st_ino)

    def release(self):
        if self._fd is None or self._pid != os.getpid():
            self._fd = None
            return
        fd, self._fd = self._fd, None
        try:
            self._unlock(fd)
        finally:
            os.close(fd)

    @property
    def held(self):
        return self._fd is not None and self._pid == os.getpid()

    @staticmethod
    def _lock(fd):
        if sys.platform == 'win32':  # pragma: no cover
            msvcrt.locking(fd, msvcrt.LK_NBLCK, 1)
        else:
            fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)

    @staticmethod
    def _unlock(fd):
        if sys.platform == 'win32':  # pragma: no cover
            msvcrt.locking(fd, msvcrt.LK_UNLCK, 1)
        else:
            fcntl.flock(fd, fcntl.LOCK_UN)
