"""Disk engine contract for large segments (SDK spec sec. 8.1).

A *disk engine* is a stateless build / apply / open / verify layer over generation directories.
It knows nothing about segment names, change numbers, ``state.json`` or locks: that is the
storage's job (``splitio.large_segments.local``). Engines ship as separate pip packages
(``splitio-ls-sqlite``, ``splitio-ls-lmdb``) and are discovered through the entry point group
``splitio.large_segments.engines`` (see ``splitio.large_segments.discovery``).
"""
import abc
import enum
import collections

# Snapshot formats (protocol spec sec. 3): 1 = plain text, 3 = SQLite file (``sa``).
FORMAT_PLAIN = 1
FORMAT_SQLITE = 3

# Delta operations as yielded by delta streams.
OP_ADD = '+'
OP_REMOVE = '-'


class Reason(enum.Enum):
    """Why a build, apply or verify failed (local storage sec. 5.2)."""

    SNAPSHOT_INVALID = 'snapshot_invalid'   # bad order, duplicate, bad key, bad file: the input is wrong
    DELTA_INVALID = 'delta_invalid'         # bad order, bad op, bad key in a delta
    COUNT_MISMATCH = 'count_mismatch'       # rows != expected keys
    DISK_FULL = 'disk_full'
    IO = 'io'
    MISSING = 'missing'                     # store directory or file does not exist
    ENGINE_UNAVAILABLE = 'engine_unavailable'
    OTHER = 'other'


class EngineError(Exception):
    """Raised by an engine when it cannot build, apply or open. Never swallowed: the storage maps it."""

    def __init__(self, reason, message='', cause=None):
        super(EngineError, self).__init__('%s: %s' % (reason.value, message) if message else reason.value)
        self.reason = reason
        self.message = message
        self.cause = cause


BuildResult = collections.namedtuple('BuildResult', ['keys'])
ApplyResult = collections.namedtuple('ApplyResult', ['keys_delta'])
# valid=True: ``keys`` is the row count. valid=False: ``reason`` is a Reason and ``detail`` a message.
VerifyResult = collections.namedtuple('VerifyResult', ['valid', 'keys', 'reason', 'detail'])


def verify_ok(keys):
    """Build a successful VerifyResult."""
    return VerifyResult(True, keys, None, '')


def verify_corrupt(reason, detail=''):
    """Build a failed VerifyResult."""
    return VerifyResult(False, 0, reason, detail)


class VerifyLevel(enum.Enum):
    """How deep ``verify`` goes."""

    QUICK = 'quick'   # header / structural check, O(1)-ish
    FULL = 'full'     # scan every row


class Handle(abc.ABC):
    """A read-only, thread-safe view of one committed store generation."""

    @abc.abstractmethod
    def contains(self, key):
        """``key`` is the evaluated key as ``str`` (engines encode it as UTF-8). Return True / False.
        MUST raise EngineError (never return False) when it cannot answer."""

    @abc.abstractmethod
    def verify(self, level):
        """Return a VerifyResult for the generation this handle serves, WITHOUT opening it a second time.

        Same checks as ``LargeSegmentDiskEngine.verify`` at the given ``VerifyLevel``. Never raises for corruption.
        The storage calls this (and not the engine's ``verify``) for every generation it has open, because some
        stores (LMDB) refuse a second open of the same path in one process.
        """

    @abc.abstractmethod
    def close(self):
        """Release the handle. Idempotent."""


class LargeSegmentDiskEngine(abc.ABC):
    """What a disk engine package provides. All paths are generation directories."""

    @abc.abstractmethod
    def name(self):
        """Short identifier used in ``largeSegments.engine`` and ``state.json``: "sqlite" | "lmdb"."""

    @abc.abstractmethod
    def version(self):
        """Integer engineVersion. A bump makes stores written by the old version Corrupt(engine_version)."""

    @abc.abstractmethod
    def accepted_formats(self):
        """Snapshot formats this engine can ingest: [1] plain text; SQLite adds 3."""

    @abc.abstractmethod
    def build_from_snapshot(self, directory, lines):
        """Build a new store in ``directory`` from an iterator of ``bytes`` lines (no terminator).

        MUST enforce strictly increasing byte order (no duplicates, no empty lines) and raise
        ``EngineError(SNAPSHOT_INVALID)`` otherwise. Returns ``BuildResult(keys)``.
        """

    def adopt_file(self, directory, path, fmt):
        """Adopt a decompressed non-text snapshot (``fmt != 1``) as the store. Optional (``sa``)."""
        raise EngineError(Reason.ENGINE_UNAVAILABLE, 'format %r not supported by engine %s' % (fmt, self.name()))

    @abc.abstractmethod
    def apply_delta(self, old_directory, new_directory, hops):
        """Write ``new_directory`` = ``old_directory`` + every hop, in order. ``old_directory`` is never modified.

        ``hops`` is an iterator of hops; each hop is an iterator of ``(op, key_bytes)`` with ``op`` in
        ``OP_ADD`` / ``OP_REMOVE``. ``keys_delta`` counts rows actually inserted minus rows actually deleted.
        """

    @abc.abstractmethod
    def open(self, directory):
        """Open a committed store read-only. Returns a Handle or raises EngineError."""

    @abc.abstractmethod
    def verify(self, directory, level):
        """Return a VerifyResult for ``directory`` at the given VerifyLevel. Never raises for corruption.

        Only for a directory this process does NOT have open (startup classification, a generation just built).
        For an open generation use ``Handle.verify``: LMDB refuses a second ``open`` of a path in the same process.
        """
