"""Storage interfaces of the large segments core (SDK spec sec. 4.2).

The sync side depends on ``LargeSegmentProducerStorage`` and the evaluation side on
``LargeSegmentConsumerStorage``. Usually one class implements both. ``LargeSegmentFileBasedStorage`` is
implemented only by the disk storage (root, lock, startup classification, shared mode).
"""
import abc


class LargeSegmentConsumerStorage(abc.ABC):
    """Evaluation side."""

    @abc.abstractmethod
    def contains(self, segment_name, key):
        """Return a ``Membership``. ERROR is corruption or I/O, never a silent NOT_IN."""


class LargeSegmentProducerStorage(abc.ABC):
    """Sync side. Every mutating call returns a typed ``ApplyOutcome``."""

    @abc.abstractmethod
    def change_number(self, segment_name):
        """Committed CN for ``since`` (None when the segment has no usable data)."""

    @abc.abstractmethod
    def segment_names(self):
        """Names of the segments that have an entry (Valid, Empty)."""

    @abc.abstractmethod
    def preflight_snapshot(self, segment_name, keys, download_bytes):
        """Check, before downloading, that a snapshot of ``keys`` keys fits. Return None or a non-committed ApplyOutcome."""

    @abc.abstractmethod
    def apply_snapshot(self, segment_name, snapshot):
        """Load a ``types.Snapshot`` as a new generation."""

    @abc.abstractmethod
    def apply_delta_chain(self, segment_name, hops, target_cn):
        """Apply every ``types.Hop`` of the chain into ONE new generation committed at ``target_cn``."""

    @abc.abstractmethod
    def set_empty(self, segment_name, cn):
        """``LS_EMPTY``: record ``cn`` with no keys."""

    @abc.abstractmethod
    def remove(self, segment_name):
        """Drop a segment (eviction). Returns None on success or raises on error."""

    @abc.abstractmethod
    def evict_unreferenced(self, referenced):
        """Remove the segments not in ``referenced`` (a set of names). Returns the names removed.

        A storage may wait before removing (the disk storage's grace period, sec. 6.7), so it is called repeatedly.
        """

    @abc.abstractmethod
    def accepted_formats(self):
        """Snapshot formats this storage can ingest (``[1]``, plus ``3`` for SQLite with ``sa`` adoption)."""

    def ensure_fresh(self, segment_name):
        """Run the full check if the store wasn't verified recently. True when the store is fine (or nothing to check).

        Default: nothing to verify (in-memory storage).
        """
        return True


class LargeSegmentFileBasedStorage(abc.ABC):
    """Disk storage only (local storage sec. 5.1, sec. 6)."""

    @abc.abstractmethod
    def open(self):
        """Filesystem check, root, ``LOCK``. Returns an ``OpenOutcome``."""

    @abc.abstractmethod
    def attach(self, env_id):
        """After the first /auth: writer initialises or validates ``layout.json``; reader waits and validates.

        Returns an ``AttachOutcome``.
        """

    @abc.abstractmethod
    def role(self):
        """``Role.WRITER`` or ``Role.READER``."""

    @abc.abstractmethod
    def on_role_change(self, callback):
        """Register ``callback(role)``: a reader that wins the lock becomes the writer."""

    @abc.abstractmethod
    def info(self, segment_name):
        """``StorageInfo`` or None."""

    @abc.abstractmethod
    def verify(self, segment_name, level):
        """Return an engine ``VerifyResult`` for the committed generation."""

    @abc.abstractmethod
    def close(self):
        """Stop timers and release handles and the lock."""
