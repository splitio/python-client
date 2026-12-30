"""LargeSegmentRegistry: per-segment state with atomic generation swap and reference-counted handles.

A *generation* is whatever answers ``contains`` for one committed store: an engine ``Handle`` or an in-memory
``FlatKeyBuffer``. An evaluation acquires the current generation, answers, and releases it. A swap publishes
the new generation atomically and retires the old one, which is closed when the last evaluation drains
(SDK spec sec. 11.3). A half-applied update is never visible.
"""
import enum
import logging
import threading

from splitio.large_segments.engine import EngineError
from splitio.large_segments.types import Membership

_LOGGER = logging.getLogger(__name__)


class State(enum.Enum):
    VALID = 'valid'
    EMPTY = 'empty'
    CAPACITY_EXCEEDED = 'capacity_exceeded'
    CORRUPT = 'corrupt'


class _Ref(object):
    """A generation plus the count of evaluations currently using it."""

    __slots__ = ('generation', '_refs', '_retired', '_closed', '_lock')

    def __init__(self, generation):
        self.generation = generation
        self._refs = 0
        self._retired = False
        self._closed = False
        self._lock = threading.Lock()

    def acquire(self):
        with self._lock:
            if self._retired:
                return False
            self._refs += 1
            return True

    def release(self):
        with self._lock:
            self._refs -= 1
            close = self._retired and self._refs == 0 and not self._closed
            if close:
                self._closed = True
        if close:
            self._close()

    def retire(self):
        with self._lock:
            self._retired = True
            close = self._refs == 0 and not self._closed
            if close:
                self._closed = True
        if close:
            self._close()

    def _close(self):
        try:
            self.generation.close()
        except Exception:  # pylint: disable=broad-except
            _LOGGER.warning('large segments: error closing a retired generation', exc_info=True)


class Entry(object):
    """Immutable snapshot of one segment's registry state."""

    __slots__ = ('state', 'ref', 'cn', 'keys')

    def __init__(self, state, ref=None, cn=None, keys=0):
        self.state = state
        self.ref = ref
        self.cn = cn
        self.keys = keys


class LargeSegmentRegistry(object):
    """Name -> Entry. Reads take no registry-wide lock; writers serialise on one small lock."""

    def __init__(self, on_error=None):
        """:param on_error: ``callback(name, entry, exc)`` run when ``contains`` raises (corruption / I/O)."""
        self._entries = {}
        self._write_lock = threading.Lock()
        self._on_error = on_error

    # ---- evaluation side -------------------------------------------------------------------------------------

    def lookup(self, name, key):
        """Return a ``Membership`` for ``key`` in segment ``name``."""
        for _ in range(3):  # a swap can retire the generation between the dict read and acquire()
            entry = self._entries.get(name)
            if entry is None or entry.state is State.CORRUPT:
                return Membership.NOT_READY
            if entry.state is State.CAPACITY_EXCEEDED:
                return Membership.CAPACITY_EXCEEDED
            if entry.state is State.EMPTY:
                return Membership.NOT_IN
            if not entry.ref.acquire():
                continue
            try:
                found = entry.ref.generation.contains(key)
            except EngineError as exc:
                _LOGGER.error('large segment %s: lookup failed (%s)', name, exc)
                if self._on_error is not None:
                    self._on_error(name, entry, exc)
                return Membership.ERROR
            finally:
                entry.ref.release()
            return Membership.IN if found else Membership.NOT_IN
        return Membership.NOT_READY

    def verify(self, name, level):
        """``VerifyResult`` of the generation currently served for ``name``, checked through its open handle.

        Returns None when there is no open generation (no entry, empty, corrupt or retired meanwhile), so the caller
        falls back to the engine's directory check, which is safe only when nothing has the directory open.
        """
        for _ in range(3):  # a swap can retire the generation between the dict read and acquire()
            entry = self._entries.get(name)
            if entry is None or entry.state is not State.VALID:
                return None
            if not entry.ref.acquire():
                continue
            try:
                return entry.ref.generation.verify(level)
            finally:
                entry.ref.release()
        return None

    # ---- sync side -------------------------------------------------------------------------------------------

    def entry(self, name):
        return self._entries.get(name)

    def names(self):
        return {n for n, e in self._entries.items() if e.state in (State.VALID, State.EMPTY)}

    def all_names(self):
        return set(self._entries)

    def change_number(self, name):
        entry = self._entries.get(name)
        if entry is None or entry.state not in (State.VALID, State.EMPTY):
            return None
        return entry.cn

    def total_keys(self, exclude=None):
        return sum(e.keys for n, e in list(self._entries.items()) if n != exclude and e.state is State.VALID)

    def publish(self, name, generation, cn, keys):
        """Atomically make ``generation`` current for ``name``; the previous one is retired."""
        self._swap(name, Entry(State.VALID, _Ref(generation), cn, keys))

    def publish_empty(self, name, cn):
        self._swap(name, Entry(State.EMPTY, None, cn, 0))

    def mark(self, name, state):
        """Mark CAPACITY_EXCEEDED or CORRUPT (retires any generation)."""
        self._swap(name, Entry(state, None, None, 0))

    def remove(self, name):
        with self._write_lock:
            old = self._entries.pop(name, None)
        self._retire(old)

    def close_all(self):
        with self._write_lock:
            olds = list(self._entries.values())
            self._entries = {}
        for old in olds:
            self._retire(old)

    def _swap(self, name, new):
        with self._write_lock:
            old = self._entries.get(name)
            self._entries[name] = new
        self._retire(old)

    @staticmethod
    def _retire(entry):
        if entry is not None and entry.ref is not None:
            entry.ref.retire()
