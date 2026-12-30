"""LargeSegmentSyncer (protocol spec sec. 7, lifecycle spec).

One sync slot per segment (idle / running / pending, coalesced), a fetch semaphore for RFD calls and a build semaphore
for verify, download and build. Failures back a segment off (full jitter, base 1 s, max 5 min, ``Retry-After``
honoured). The syncer never decides *which* segments to sync: callers enqueue names (``request``).
"""
import collections
import contextlib
import logging
import random
import threading
import time
from concurrent.futures import ThreadPoolExecutor

from splitio.auth.core import AuthError
from splitio.large_segments.fetcher import FetchError, T_EMPTY
from splitio.large_segments.types import ApplyKind, ApplyOutcome, Hop, Snapshot

_LOGGER = logging.getLogger(__name__)

BACKOFF_BASE = 1.0
BACKOFF_MAX = 300.0
MAX_DELTA_RATIO = 0.3           # spec §7.3 size rule: sum(dl.s) / sn.s, fixed, not configurable

# status values of ``SyncResult``
UP_TO_DATE = 'up_to_date'
UPDATED = 'updated'
EMPTY = 'empty'
FAILED = 'failed'
NOT_READY = 'ls_not_ready'      # 404: the backend hasn't published the segment yet, keep retrying
SKIPPED = 'skipped'             # backing off, or already newer

class _SyncStats(object):
    """What one sync did, for the update log line: how it was loaded, how much came down and how long it took."""

    def __init__(self, since):
        self.since = since
        self.mode = 'snapshot'
        self.fallback = ''            # why a delta chain was not used, when it was tried
        self.files = 0
        self.wire_bytes = 0
        self.download_seconds = 0.0
        self.compressed = False
        self.apply_seconds = 0.0
        self.started = time.time()

    def downloaded(self, downloaded):
        self.files += 1
        self.wire_bytes += downloaded.size
        self.download_seconds += downloaded.seconds
        self.compressed = self.compressed or downloaded.compression != 0


def _human_bytes(count):
    if count < 1024:
        return '%d B' % count
    for unit in ('KB', 'MB', 'GB'):
        count /= 1024.0
        if count < 1024 or unit == 'GB':
            return '%.1f %s' % (count, unit)


SyncResult = collections.namedtuple('SyncResult', ['status', 'cn', 'reason', 'retry_after'])
SyncResult.__new__.__defaults__ = (None,)


class _Slot(object):
    __slots__ = ('running', 'pending', 'pending_full', 'pending_definition', 'failures', 'next_attempt')

    def __init__(self):
        self.running = False
        self.pending = False
        self.pending_full = False
        self.pending_definition = None      # newest push payload recorded while a sync was running (spec §7.6)
        self.failures = 0
        self.next_attempt = 0.0


class LargeSegmentSyncer(object):
    """Drives fetch -> download -> apply for large segments against a ``LargeSegmentProducerStorage``."""

    def __init__(self, fetcher, producer, max_concurrent_syncs=2, max_concurrent_fetches=5, prefer_sqlite_artifact=True,
                 clock=time.time, rng=random.random, on_result=None):
        self._fetcher = fetcher
        self._producer = producer
        self._prefer_sa = prefer_sqlite_artifact
        self._clock = clock
        self._rng = rng
        self._on_result = on_result
        self._fetch_sem = threading.BoundedSemaphore(max_concurrent_fetches)
        self._build_sem = threading.BoundedSemaphore(max_concurrent_syncs)
        self._pool = ThreadPoolExecutor(max_workers=max_concurrent_fetches, thread_name_prefix='ls-sync')
        self._lock = threading.Lock()
        self._slots = {}
        self._stopped = False
        self._stop_event = threading.Event()
        self.counters = collections.Counter()

    # ---- scheduling ------------------------------------------------------------------------------------------

    def request(self, name, full=False, respect_backoff=True, definition=None):
        """Enqueue a sync of ``name``. Coalesces with one that is running. ``full`` = RFD without ``since``
        (corruption recovery). ``definition`` is a push notification entry (spec §7.6): it is applied from the payload
        when it fits the local CN, and the RFD is fetched otherwise. A push is a new event, so it skips the failure
        backoff. Returns False when nothing was scheduled."""
        with self._lock:
            if self._stopped:
                return False
            slot = self._slots.setdefault(name, _Slot())
            if slot.running:
                slot.pending = True
                slot.pending_full = slot.pending_full or full
                newest = slot.pending_definition
                if definition is not None and (newest is None or definition.cn >= newest.cn):
                    slot.pending_definition = definition
                return True
            if respect_backoff and not full and definition is None and self._clock() < slot.next_attempt:
                return False
            slot.running = True
        self._pool.submit(self._run, name, full, definition)
        return True

    def forget(self, name):
        with self._lock:
            self._slots.pop(name, None)

    def stop(self, wait=True):
        with self._lock:
            self._stopped = True
        self._stop_event.set()
        self._pool.shutdown(wait=wait)

    def _run(self, name, full, definition=None):
        rechecked = False
        while True:
            result = self.sync_segment(name, full, definition, rechecked)
            with self._lock:
                slot = self._slots.setdefault(name, _Slot())
                self._record(slot, result)
                if slot.pending and not self._stopped and result.status != FAILED:
                    slot.pending, full, slot.pending_full = False, slot.pending_full, False
                    definition, slot.pending_definition = slot.pending_definition, None
                    rechecked = True
                    continue
                slot.pending = slot.pending_full = False
                slot.pending_definition = None
                slot.running = False
                return

    def _record(self, slot, result):
        self.counters['sync_' + result.status] += 1
        if result.status in (FAILED, NOT_READY):
            slot.failures += 1
            retry_after = result.retry_after
            delay = self._rng() * min(BACKOFF_MAX, BACKOFF_BASE * (2 ** min(slot.failures - 1, 16)))
            slot.next_attempt = self._clock() + max(delay, retry_after or 0)
        else:
            slot.failures = 0
            slot.next_attempt = 0.0

    def backoff_remaining(self, name):
        with self._lock:
            slot = self._slots.get(name)
            return max(0.0, slot.next_attempt - self._clock()) if slot else 0.0

    # ---- one sync --------------------------------------------------------------------------------------------

    def sync_segment(self, name, full=False, definition=None, rechecked=False):
        """Run one sync synchronously. Never raises: returns a ``SyncResult``. ``definition`` is a push entry;
        ``rechecked`` marks one that waited in the slot behind another sync (spec §7.6 step 3)."""
        try:
            result = self._sync(name, full, definition, rechecked)
        except FetchError as exc:
            result = self._fetch_failure(name, exc)
        except AuthError as exc:
            _LOGGER.warning('large segment %s: authentication failed: %s', name, exc)
            result = SyncResult(FAILED, None, 'auth')
        except Exception:  # pylint: disable=broad-except
            _LOGGER.exception('large segment %s: unexpected sync error', name)
            result = SyncResult(FAILED, None, 'unexpected')
        if self._on_result is not None:
            with contextlib.suppress(Exception):
                self._on_result(name, result)
        return result

    @staticmethod
    def _fetch_failure(name, exc):
        if exc.status == 404:
            _LOGGER.info('large segment %s: not published yet (404)', name)
            result = SyncResult(NOT_READY, None, 'not_found')
        else:
            _LOGGER.warning('large segment %s: fetch failed: %s', name, exc)
            result = SyncResult(FAILED, None, exc.reason)
        return result._replace(retry_after=exc.retry_after)

    def _payload_fits(self, definition, since):
        """A push entry that waited behind another sync is still usable if it is already covered by the local CN,
        or is an empty definition, or its delta window still starts at the local CN (spec §7.6 step 3)."""
        if since is not None and definition.cn <= since:
            return True
        return definition.type == T_EMPTY or self.chain_window(definition, since) is not None

    def _sync(self, name, full, definition=None, rechecked=False):
        since = None if full else self._producer.change_number(name)
        stats = _SyncStats(since)
        pushed = definition is not None
        if pushed and rechecked and not self._payload_fits(definition, since):
            definition, pushed = None, False       # stale chain: the RFD is the safe answer
        if definition is None:
            with self._fetch_sem:
                definition = self._fetcher.fetch_definition(name, since)
            if definition is None:
                return SyncResult(UP_TO_DATE, since, '')
        # commit backstop: someone else (another trigger) may have gotten there while we waited
        current = self._producer.change_number(name)
        if not full and current is not None and current >= definition.cn:
            return SyncResult(UP_TO_DATE, current, '')
        if definition.type == T_EMPTY:
            outcome = self._producer.set_empty(name, definition.cn)
            return self._outcome(name, outcome, EMPTY)
        if pushed and not self._push_delay(definition):
            return SyncResult(SKIPPED, None, 'stopped')
        with self._build_sem:
            window = None if full or since is None else self.chain_window(definition, since)
            if window is not None:
                outcome = self._apply_chain(name, definition, window, stats)
                if outcome is not None and outcome.committed:
                    return self._outcome(name, outcome, UPDATED, stats)
                stats.fallback = outcome.reason if outcome is not None else 'download'
                _LOGGER.info('large segment %s: delta chain not applied (%s), loading the snapshot', name,
                             stats.fallback)
                stats.files, stats.wire_bytes, stats.download_seconds = 0, 0, 0.0   # report the snapshot load alone
            stats.mode = 'snapshot'
            return self._outcome(name, self._apply_snapshot(name, definition, stats), UPDATED, stats)

    def _push_delay(self, definition):
        """Wait a random time in ``[0, i)`` ms before the first download of a push-triggered sync (spec §7.4.1 step 1),
        so SDKs that get the same notification don't all download at once. False if the syncer stopped meanwhile."""
        delay = self._rng() * (definition.notification_delay_ms or 0) / 1000.0
        if delay > 0:
            self._stop_event.wait(delay)
        return not self._stop_event.is_set()

    @staticmethod
    def chain_window(definition, since):
        """The ``dl`` entries to apply on top of ``since`` (spec §7.3): the entry starting at ``since`` and every
        later one, or None if there is no such entry or the window fails the contiguity, tip or size checks."""
        dl = definition.dl or []
        start = next((i for i, f in enumerate(dl) if f.sc == since), None)
        if start is None or definition.sn is None or definition.sn.size <= 0:
            return None
        window = dl[start:]
        if window[-1].tc != definition.cn or any(f.format != 2 for f in window):
            return None
        if any(window[i].sc != window[i - 1].tc for i in range(1, len(window))):
            return None
        if sum(f.size for f in window) / definition.sn.size > MAX_DELTA_RATIO:
            return None
        return window

    def _apply_chain(self, name, definition, window, stats):
        files = []
        stats.mode = 'delta chain (%d hop%s)' % (len(window), '' if len(window) == 1 else 's')
        try:
            for file_object in window:
                files.append((file_object, self._fetcher.download(file_object)))
                stats.downloaded(files[-1][1])
            hops = [Hop(f.sc, f.tc, d.lines()) for f, d in files]
            applying = time.time()
            try:
                return self._producer.apply_delta_chain(name, hops, definition.cn)
            finally:
                stats.apply_seconds = time.time() - applying
        except FetchError as exc:
            _LOGGER.info('large segment %s: delta download failed (%s)', name, exc.reason)
            return None
        finally:
            for _, downloaded in files:
                downloaded.close()

    def _apply_snapshot(self, name, definition, stats):
        file_object = definition.sn
        if file_object is None:
            return _invalid('dto_malformed: no snapshot')
        accepted = self._producer.accepted_formats()
        if self._prefer_sa and definition.sa and 3 in accepted:
            file_object = definition.sa[0]  # adoption seam: no engine accepts f=3 yet (acceptedFormats == [1])
        if file_object.format not in accepted:
            return _invalid('format_unsupported: f=%d' % file_object.format)
        preflight = self._producer.preflight_snapshot(name, file_object.keys, file_object.size)
        if preflight is not None:
            return preflight
        downloaded = self._fetcher.download(file_object)
        stats.downloaded(downloaded)
        applying = time.time()
        try:
            return self._producer.apply_snapshot(
                name, Snapshot(definition.cn, file_object.keys, file_object.format, downloaded.lines()))
        finally:
            stats.apply_seconds = time.time() - applying
            downloaded.close()

    def _outcome(self, name, outcome, ok_status, stats=None):
        if outcome.committed:
            if stats is None or ok_status == EMPTY:
                _LOGGER.info('large segment %s: cn=%s keys=%s (%s)', name, outcome.cn, outcome.keys, ok_status)
            else:
                _LOGGER.info(
                    'large segment %s: updated via %s, cn %s -> %s, %s keys; downloaded %s in %d file%s%s (%.1fs), '
                    'applied in %.1fs, total %.1fs%s', name, stats.mode, stats.since if stats.since is not None else 'none',
                    outcome.cn, outcome.keys, _human_bytes(stats.wire_bytes), stats.files, '' if stats.files == 1 else 's',
                    ', gzip' if stats.compressed else '', stats.download_seconds, stats.apply_seconds,
                    time.time() - stats.started, ' [delta chain failed: %s]' % stats.fallback if stats.fallback else '')
            return SyncResult(ok_status, outcome.cn, '')
        if outcome.kind is ApplyKind.CAPACITY_EXCEEDED:
            _LOGGER.warning('large segment %s: does not fit memory.maxKeys, evaluations return ls_capacity_exceeded', name)
        else:
            _LOGGER.warning('large segment %s: not applied: %s (%s)', name, outcome.kind.value, outcome.reason)
        return SyncResult(FAILED, None, outcome.reason or outcome.kind.value)


def _invalid(reason):
    return ApplyOutcome.invalid(reason)

