"""Storage maintenance driven by the manager: eviction of unreferenced segments and repair of corrupt ones."""
import logging

_LOGGER = logging.getLogger(__name__)


class StorageHousekeeping(object):
    """Keeps the stored segments in line with what the flags reference, and re-syncs the ones found corrupt."""

    def __init__(self, storage, syncer):
        self._storage = storage
        self._syncer = syncer

    def evict_unreferenced(self, referenced):
        """Drop stored segments that no flag references and forget their sync state. Returns the names dropped.

        Call it on every sweep: the disk storage only removes a segment after it has stayed unreferenced for its
        grace period (sec. 6.7), so a single call never removes anything there.
        """
        evicted = self._storage.evict_unreferenced(referenced)
        for name in evicted:
            self._syncer.forget(name)
        if evicted:
            _LOGGER.info('large segments: evicted unreferenced segments %s', ', '.join(sorted(evicted)))
        return evicted

    def on_corruption(self, name):
        """The storage dropped ``name`` as corrupt: fetch it again in full (``since`` unset)."""
        self._syncer.request(name, full=True)
