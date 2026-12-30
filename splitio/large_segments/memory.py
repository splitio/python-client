"""In-memory large segment storage (SDK spec sec. 8.4): a storage, not an engine.

Each segment is one packed, sorted key buffer: a contiguous ``bytes`` object holding the UTF-8 keys back to
back plus an ``array('I')`` of start offsets (the last element is the total length). No per-key Python objects.
Lookups binary-search raw bytes (unsigned byte order, sec. 9). No root, no lock, no startup classification: after a
restart every segment is downloaded again as a full snapshot. Capped by ``largeSegments.memory.maxKeys``.
"""
import array
import logging
import threading

from splitio.large_segments.engine import FORMAT_PLAIN, OP_ADD
from splitio.large_segments.keyrules import InvalidKey, parse_delta, strictly_increasing
from splitio.large_segments.registry import LargeSegmentRegistry, State
from splitio.large_segments.storage import LargeSegmentConsumerStorage, LargeSegmentProducerStorage
from splitio.large_segments.types import ApplyOutcome, Membership

_LOGGER = logging.getLogger(__name__)
_MAX_BUFFER = 0xFFFFFFFF  # offsets are uint32


class FlatKeyBuffer(object):
    """Immutable sorted key set: ``data`` (concatenated keys) + ``offsets`` (len = count + 1)."""

    __slots__ = ('data', 'offsets')

    def __init__(self, data, offsets):
        self.data = data
        self.offsets = offsets

    @property
    def count(self):
        return len(self.offsets) - 1

    def contains(self, key):
        target = key.encode('utf-8') if isinstance(key, str) else key
        data, offsets = self.data, self.offsets
        lo, hi = 0, len(offsets) - 1
        while lo < hi:
            mid = (lo + hi) >> 1
            probe = data[offsets[mid]:offsets[mid + 1]]
            if probe < target:
                lo = mid + 1
            elif probe > target:
                hi = mid
            else:
                return True
        return False

    def key_at(self, i):
        return self.data[self.offsets[i]:self.offsets[i + 1]]

    def lower_bound(self, target):
        """Index of the first key >= ``target``."""
        data, offsets = self.data, self.offsets
        lo, hi = 0, len(offsets) - 1
        while lo < hi:
            mid = (lo + hi) >> 1
            if data[offsets[mid]:offsets[mid + 1]] < target:
                lo = mid + 1
            else:
                hi = mid
        return lo

    def close(self):
        """Nothing to release: memory goes with the object once the last evaluation lets go."""

    @classmethod
    def build(cls, keys):
        """Pack an iterator of already validated, sorted ``bytes`` keys."""
        data = bytearray()
        offsets = array.array('I', [0])
        for key in keys:
            data += key
            if len(data) > _MAX_BUFFER:
                raise InvalidKey('segment is larger than 4 GiB')
            offsets.append(len(data))
        return cls(bytes(data), offsets)

    @classmethod
    def empty(cls):
        return cls(b'', array.array('I', [0]))


def merge(base, ops):
    """Merge sorted ``(op, key)`` into ``base``; returns ``(new_buffer, keys_delta)``.

    ``ops`` maps key -> '+' | '-' (already collapsed across hops, last op wins). Both sides are walked in order;
    runs of untouched keys are copied in bulk.
    """
    data = bytearray()
    offsets = array.array('I', [0])
    changed = 0
    i, n = 0, base.count
    for key in sorted(ops):
        j = base.lower_bound(key)
        if j > i:                               # copy the untouched run [i, j) in bulk
            start, end = base.offsets[i], base.offsets[j]
            shift = len(data) - start
            data += base.data[start:end]
            offsets.extend(o + shift for o in base.offsets[i + 1:j + 1])
            i = j
        present = i < n and base.key_at(i) == key
        if ops[key] == OP_ADD:
            if present:
                continue                        # insert-or-ignore: the key stays (copied with the next run)
            data += key
            offsets.append(len(data))
            changed += 1
        elif present:
            i += 1                              # delete-if-present: skip it
            changed -= 1
        if len(data) > _MAX_BUFFER:
            raise InvalidKey('segment is larger than 4 GiB')
    if i < n:
        start, end = base.offsets[i], base.offsets[n]
        shift = len(data) - start
        data += base.data[start:end]
        offsets.extend(o + shift for o in base.offsets[i + 1:n + 1])
    if len(data) > _MAX_BUFFER:
        raise InvalidKey('segment is larger than 4 GiB')
    return FlatKeyBuffer(bytes(data), offsets), changed


class MemoryLargeSegmentStorage(LargeSegmentConsumerStorage, LargeSegmentProducerStorage):
    """All large segments of the process, held in RAM up to ``max_keys`` in total."""

    def __init__(self, max_keys):
        self._max_keys = max_keys
        self._registry = LargeSegmentRegistry()
        self._commit_lock = threading.Lock()

    # ---- consumer --------------------------------------------------------------------------------------------

    def contains(self, segment_name, key):
        return self._registry.lookup(segment_name, key)

    # ---- producer --------------------------------------------------------------------------------------------

    def change_number(self, segment_name):
        return self._registry.change_number(segment_name)

    def segment_names(self):
        return self._registry.names()

    def accepted_formats(self):
        return [FORMAT_PLAIN]

    def preflight_snapshot(self, segment_name, keys, download_bytes):
        if self._fits(segment_name, keys):
            return None
        return self._refuse(segment_name, keys)

    def apply_snapshot(self, segment_name, snapshot):
        if snapshot.format != FORMAT_PLAIN:
            return ApplyOutcome.invalid('format_unsupported')
        if not self._fits(segment_name, snapshot.k):
            return self._refuse(segment_name, snapshot.k)
        try:
            buf = FlatKeyBuffer.build(strictly_increasing(snapshot.data))
        except InvalidKey as exc:
            return ApplyOutcome.invalid('snapshot_invalid: %s' % exc)
        if buf.count != snapshot.k:
            return ApplyOutcome.invalid('count_mismatch: got %d, expected %d' % (buf.count, snapshot.k))
        return self._commit(segment_name, buf, snapshot.cn)

    def apply_delta_chain(self, segment_name, hops, target_cn):
        entry = self._registry.entry(segment_name)
        if entry is None or entry.state is not State.VALID:
            return ApplyOutcome.error('no_base_generation')
        base = entry.ref.generation
        collapsed = {}
        try:
            for hop in hops:
                for op, key in parse_delta(hop.ops):
                    collapsed[key] = op
            merged, _ = merge(base, collapsed)
        except InvalidKey as exc:
            return ApplyOutcome.invalid('delta_invalid: %s' % exc)
        if not self._fits(segment_name, merged.count):
            # a delta that grows past the cap is discarded: the segment keeps serving its current CN (sec. 8.4)
            _LOGGER.error('large segment %s: delta would hold %d keys, over largeSegments.memory.maxKeys=%d; '
                          'keeping cn=%s', segment_name, merged.count, self._max_keys, entry.cn)
            return ApplyOutcome.capacity_exceeded('delta_over_cap')
        return self._commit(segment_name, merged, target_cn)

    def set_empty(self, segment_name, cn):
        self._registry.publish_empty(segment_name, cn)
        return ApplyOutcome.ok(cn, 0)

    def remove(self, segment_name):
        self._registry.remove(segment_name)

    def evict_unreferenced(self, referenced):
        evicted = [name for name in self._registry.all_names() if name not in referenced]
        for name in evicted:
            self._registry.remove(name)
        return evicted

    # ---- helpers ---------------------------------------------------------------------------------------------

    def total_keys(self):
        return self._registry.total_keys()

    def close(self):
        self._registry.close_all()

    def _fits(self, name, keys):
        return self._registry.total_keys(exclude=name) + keys <= self._max_keys

    def _refuse(self, name, keys):
        _LOGGER.error('large segment %s: %d keys do not fit under largeSegments.memory.maxKeys=%d '
                      '(%d held by other segments); evaluations return control / ls_capacity_exceeded',
                      name, keys, self._max_keys, self._registry.total_keys(exclude=name))
        entry = self._registry.entry(name)
        if entry is None or entry.state is not State.VALID:
            self._registry.mark(name, State.CAPACITY_EXCEEDED)
        return ApplyOutcome.capacity_exceeded()

    def _commit(self, name, buf, cn):
        with self._commit_lock:  # backstop: another segment may have been admitted since the pre-check
            if not self._fits(name, buf.count):
                return self._refuse(name, buf.count)
            self._registry.publish(name, buf, cn, buf.count)
        return ApplyOutcome.ok(cn, buf.count)
