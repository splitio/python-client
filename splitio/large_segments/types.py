"""Shared value types: membership results, apply outcomes, snapshot / delta inputs, control labels."""
import collections
import enum


class Membership(enum.Enum):
    """Result of ``LargeSegmentConsumerStorage.contains`` (SDK spec sec. 4.2, sec. 10)."""

    IN = 'in'
    NOT_IN = 'not_in'
    NOT_READY = 'not_ready'                    # -> control / ls_not_ready
    CAPACITY_EXCEEDED = 'capacity_exceeded'    # in-memory storage only -> control / ls_capacity_exceeded
    ENGINE_MISSING = 'engine_missing'          # no engine / disabled -> control / ls_engine_missing
    ERROR = 'error'                            # corruption or I/O: -> control / ls_not_ready, never a silent NOT_IN


class Labels(object):
    """Impression labels returned with ``control`` when a large segment can't answer (SDK spec sec. 10)."""

    ENGINE_MISSING = 'ls_engine_missing'
    NOT_READY = 'ls_not_ready'
    CAPACITY_EXCEEDED = 'ls_capacity_exceeded'


class ApplyKind(enum.Enum):
    """Outcome kinds of the producer storage (typed outcomes, local storage principle 6)."""

    COMMITTED = 'committed'
    INVALID = 'invalid'
    DISK_FULL = 'disk_full'
    CAPACITY_EXCEEDED = 'capacity_exceeded'    # in-memory only: the segment would not fit under memory.maxKeys
    ERROR = 'error'


class ApplyOutcome(collections.namedtuple('ApplyOutcome', ['kind', 'cn', 'keys', 'reason'])):
    """What ``applySnapshot`` / ``applyDeltaChain`` / ``setEmpty`` did. Callers act on ``kind``, no second read."""

    __slots__ = ()

    @property
    def committed(self):
        return self.kind is ApplyKind.COMMITTED

    @classmethod
    def ok(cls, cn, keys):
        return cls(ApplyKind.COMMITTED, cn, keys, '')

    @classmethod
    def invalid(cls, reason):
        return cls(ApplyKind.INVALID, None, None, reason)

    @classmethod
    def disk_full(cls, reason=''):
        return cls(ApplyKind.DISK_FULL, None, None, reason or 'disk_full')

    @classmethod
    def capacity_exceeded(cls, reason=''):
        return cls(ApplyKind.CAPACITY_EXCEEDED, None, None, reason or 'capacity_exceeded')

    @classmethod
    def error(cls, reason):
        return cls(ApplyKind.ERROR, None, None, reason)


# ``data`` is an iterator of ``bytes`` lines (decompressed, no terminator). ``k`` is the expected key count.
Snapshot = collections.namedtuple('Snapshot', ['cn', 'k', 'format', 'data'])
# ``ops`` is an iterator of ``(op, key_bytes)``; ``sc`` / ``tc`` are the hop's source and target change numbers.
Hop = collections.namedtuple('Hop', ['sc', 'tc', 'ops'])

StorageInfo = collections.namedtuple(
    'StorageInfo', ['engine', 'engine_version', 'cn', 'build', 'keys', 'verified_at', 'startup_class'])


class Role(enum.Enum):
    """Whether this process writes the root or only reads it (shared mode, local storage sec. 6)."""

    WRITER = 'writer'
    READER = 'reader'


class SegmentClass(enum.Enum):
    """Startup classification (local storage sec. 5.2). ``Rebuildable`` is proxy-only, so it isn't here."""

    VALID = 'valid'
    EMPTY = 'empty'
    CORRUPT = 'corrupt'


class OpenOutcome(enum.Enum):
    """Result of ``FileBasedStorage.open`` (local storage sec. 5.1 steps 0-1)."""

    WRITER = 'writer'
    READER = 'reader'
    FOREIGN_DIRECTORY = 'foreign_directory'
    UNSUPPORTED_FILESYSTEM = 'unsupported_filesystem'
    ERROR = 'error'


class AttachOutcome(enum.Enum):
    """Result of ``FileBasedStorage.attach`` (after the first /auth)."""

    READY = 'ready'
    FOREIGN_ENVIRONMENT = 'foreign_environment'
    LAYOUT_MISMATCH = 'layout_mismatch'
    WAITING = 'waiting'


class LargeSegmentsError(Exception):
    """Raised for configuration errors (never for runtime sync failures, which are typed outcomes)."""
