"""LargeSegmentManager: wires config -> engine resolution -> storage -> syncer, and owns the sweep thread.

The manager is the only object the rest of the SDK knows. The evaluation side gets ``consumer`` (a
``LargeSegmentConsumerStorage``); the flag synchronizer calls ``on_flags_synced()``; ``stop()`` shuts it all down.
"""
import logging
import threading
import time

from splitio.large_segments import discovery
from splitio.auth.core import AuthError
from splitio.large_segments.config import LargeSegmentsConfig
from splitio.large_segments.fetcher import Definition, FetchError, LargeSegmentFetcher
from splitio.large_segments.housekeeping import StorageHousekeeping
from splitio.large_segments.quiet import quiet_client
from splitio.large_segments.local.disk import DiskLargeSegmentStorage
from splitio.large_segments.memory import MemoryLargeSegmentStorage
from splitio.large_segments.storage import LargeSegmentConsumerStorage
from splitio.large_segments.syncer import LargeSegmentSyncer
from splitio.large_segments.types import AttachOutcome, LargeSegmentsError, Membership, OpenOutcome, Role

_LOGGER = logging.getLogger(__name__)
_ATTACH_RETRY = 2.0
_READY_POLL = 0.05    # seconds between readiness checks in wait_ready


class MissingEngineStorage(LargeSegmentConsumerStorage):
    """Consumer used when large segments are disabled or no engine is available: every lookup says so."""

    def contains(self, segment_name, key):
        return Membership.ENGINE_MISSING


def referenced_names(split_storage, rbs_storage):
    """Large segment names referenced by the current flags and rule-based segments."""
    from splitio.models.grammar.matchers.keys import LargeSegmentMatcher
    names = set()
    objects = list(split_storage.get_all_splits())
    if rbs_storage is not None:
        objects.extend(rbs_storage.fetch_many(list(rbs_storage.get_segment_names())).values())
    for obj in objects:
        if obj is None:
            continue
        for condition in obj.conditions:
            names.update(m.large_segment_name for m in condition.matchers if isinstance(m, LargeSegmentMatcher))
    return names


class CachedReferences(object):
    """Referenced large segment names kept as a snapshot, for flag storages that can't be read from the manager's thread.

    The asyncio flag storages are coroutine based and guarded by an ``asyncio.Lock``, so the manager's sweeper thread
    must not touch them. The event loop refreshes this snapshot after each flag sync; the thread only reads it.
    Starts empty: until the first refresh nothing is swept (and nothing is evicted, see ``on_flags_synced``).
    """

    def __init__(self):
        self._names = frozenset()

    def __call__(self):
        return self._names  # replaced atomically, never mutated

    async def refresh(self, split_storage, rbs_storage=None):
        """Recompute from the asyncio flag storages (run on the event loop)."""
        from splitio.models.grammar.matchers.keys import LargeSegmentMatcher
        objects = list(await split_storage.get_all_splits())
        if rbs_storage is not None:
            names = await rbs_storage.get_segment_names()
            objects.extend((await rbs_storage.fetch_many(list(names))).values())
        found = set()
        for obj in objects:
            if obj is None:
                continue
            for condition in obj.conditions:
                found.update(m.large_segment_name for m in condition.matchers if isinstance(m, LargeSegmentMatcher))
        self._names = frozenset(found)


class LargeSegmentManager(object):
    """Facade over the large segments machinery. Safe to construct when disabled or without an engine."""

    def __init__(self, raw_config, http_client, sdk_key, split_storage, rbs_storage=None, headers=None, proxies=None,
                 sdk_metadata=None, token_source=None, fetcher=None,
                 factories=None, referenced_provider=None, deferred_open=False):
        """``deferred_open``: the factory is preforked (``preforkedInitialization``), so the disk root is not opened
        (and ``LOCK`` not taken) until ``start()`` runs, in the process that will actually serve and sync. A master
        that opened it here would keep the lock for its whole life, never sync, and leave every worker a reader."""
        self._cfg = LargeSegmentsConfig(raw_config)
        self._deferred_open = deferred_open
        self._open_pending = False
        self._split_storage = split_storage
        self._rbs_storage = rbs_storage
        self._referenced = referenced_provider or (lambda: referenced_names(split_storage, rbs_storage))
        self._consumer = MissingEngineStorage()
        self._storage = None
        self._syncer = None
        self._housekeeping = None
        self._tokens = None
        self._thread = None
        self._wake = threading.Event()
        self._stop = threading.Event()
        self._flags_synced = False
        self._attached = False
        self._held = {}             # push entries that arrived before the first flag sync or the attach, newest per name
        self._lock = threading.Lock()
        self.active = False
        if not self._cfg.enabled:
            _LOGGER.debug('large segments are disabled: no largeSegments configuration')
            return
        resolution = discovery.resolve(self._cfg, factories)  # LargeSegmentsError propagates: configuration error
        if resolution.missing:
            return
        if not self._build_storage(resolution):
            return
        http_client = quiet_client(http_client)
        if token_source is None:
            raise ValueError('large segments need the factory\'s shared token source')
        self._tokens = token_source
        self._fetcher = fetcher or LargeSegmentFetcher(http_client, self._tokens, sdk_key, headers, proxies)
        self._syncer = LargeSegmentSyncer(
            self._fetcher, self._storage, self._cfg.max_concurrent_syncs, self._cfg.max_concurrent_fetches,
            self._cfg.prefer_sqlite_artifact)
        self._housekeeping = StorageHousekeeping(self._storage, self._syncer)
        if isinstance(self._storage, DiskLargeSegmentStorage):
            self._storage.set_corruption_listener(self._housekeeping.on_corruption)
        self._consumer = self._storage
        self.active = True

    # ---- construction ----------------------------------------------------------------------------------------

    def _build_storage(self, resolution):
        if resolution.memory:
            self._storage = MemoryLargeSegmentStorage(self._cfg.memory_max_keys)
            self._attached = True
            return True
        if not self._cfg.storage_path:
            _LOGGER.error('largeSegments.storagePath is required for the %s engine; large segments will return '
                          'control / ls_engine_missing', resolution.engine.name)
            return False
        storage = DiskLargeSegmentStorage(
            self._cfg.storage_path, resolution.engine, self._cfg.full_check_interval, self._cfg.verification,
            self._cfg.min_free_disk_bytes)
        storage.on_role_change(self._on_role_change)
        self._storage = storage
        if self._deferred_open:
            self._open_pending = True
            return True
        if self._open_storage():
            return True
        self._storage = None
        return False

    def _open_storage(self):
        """Open the root and compete for ``LOCK``. False (with the error logged) when the root is unusable."""
        outcome = self._storage.open()
        if outcome in (OpenOutcome.WRITER, OpenOutcome.READER):
            return True
        _LOGGER.error('large segments storage at %s is unusable (%s); large segments will return '
                      'control / ls_engine_missing', self._cfg.storage_path, outcome.value)
        return False

    @property
    def consumer(self):
        """The evaluation-side storage (never None)."""
        return self._consumer

    @property
    def config(self):
        return self._cfg

    # ---- lifecycle -------------------------------------------------------------------------------------------

    def start(self):
        """Start the sweep thread. Idempotent; a no-op when inactive."""
        if not self.active or self._thread is not None:
            return
        if self._open_pending:
            self._open_pending = False
            if not self._open_storage():
                self._consumer = MissingEngineStorage()
                self.active = False
                return
        self._thread = threading.Thread(target=self._run, name='ls-sweeper', daemon=True)
        self._thread.start()

    def stop(self):
        self._stop.set()
        self._wake.set()
        if self._thread is not None and self._thread is not threading.current_thread():
            self._thread.join(timeout=5)
        if self._syncer is not None:
            self._syncer.stop(wait=False)
        if self._storage is not None and hasattr(self._storage, 'close'):
            self._storage.close()
        self.active = False

    def is_ready(self):
        """Readiness for ``block_until_ready(wait_for_large_segments=True)`` (SDK spec lifecycle 11.1.1).

        True when there is nothing to wait for (inactive: disabled, engine missing, configuration error, stopped), or
        when the first flag sync is done and every segment the flags reference is ``Valid`` or ``Empty`` here (a
        reader process counts what it sees in the shared root). Never ready before the first flag sync: the
        referenced segments are only known then.
        """
        if not self.active:
            return True
        with self._lock:
            if not self._flags_synced:
                return False
        return set(self._referenced()) <= set(self._storage.segment_names())

    def wait_ready(self, timeout=None):
        """Block until ``is_ready()``. True when ready, False when ``timeout`` seconds (None = forever) expire."""
        deadline = None if timeout is None else time.monotonic() + max(0.0, timeout)
        while not self.is_ready():
            remaining = None if deadline is None else deadline - time.monotonic()
            if remaining is not None and remaining <= 0:
                return False
            self._stop.wait(_READY_POLL if remaining is None else min(_READY_POLL, remaining))
        return True

    def on_flags_synced(self):
        """Called after a flag sync: new flag references are swept and unreferenced segments evicted."""
        with self._lock:
            self._flags_synced = True
        self._wake.set()

    def on_notification(self, entries):
        """``ls[]`` entries of an ``LS_DEFINITION_UPDATE_V2`` push (spec §7.6). Only queues work, so it is safe on the
        SSE thread. Entries for segments no flag references are ignored. Entries that arrive before the first flag
        sync (the references aren't known yet) or before the storage is attached are held until then. A notification
        with no entries, or one that doesn't parse, triggers a sweep, which fetches the RFD of every referenced
        segment (the wake event debounces repeated ones). Readers ignore it: they follow the writer's ``state.json``."""
        if not self.active or self._storage_role() is not Role.WRITER:
            return
        definitions = self._parse_entries(entries)
        if definitions is None:
            self._wake.set()
            return
        with self._lock:
            if not (self._flags_synced and self._attached):
                for definition in definitions:
                    held = self._held.get(definition.name)
                    if held is None or definition.cn >= held.cn:
                        self._held[definition.name] = definition
                return
        self._dispatch(definitions)

    # ---- internals -------------------------------------------------------------------------------------------

    @staticmethod
    def _parse_entries(entries):
        """The entries as ``Definition`` objects (the RFD DTO), or None if there are none or any is malformed."""
        if not isinstance(entries, list) or not entries:
            return None
        try:
            return [Definition(raw) for raw in entries]
        except (FetchError, AttributeError, TypeError, ValueError) as exc:
            _LOGGER.warning('large segments: unparseable LS_DEFINITION_UPDATE_V2 notification (%s), syncing from the RFD',
                            exc)
            return None

    def _dispatch(self, definitions):
        referenced = self._referenced()
        for definition in definitions:
            if definition.name in referenced:
                self._syncer.request(definition.name, definition=definition)
            else:
                _LOGGER.debug('large segments: ignoring push entry for unreferenced segment %s', definition.name)

    def _release_held(self):
        with self._lock:
            held, self._held = self._held, {}
        if held:
            self._dispatch(held.values())

    def _on_role_change(self, role):
        if role is Role.WRITER:
            self._wake.set()

    def _attach(self):
        if self._attached:
            return True
        try:
            outcome = self._storage.attach(self._tokens.current().response.env_id)
        except AuthError as exc:
            _LOGGER.warning('large segments: could not authenticate yet: %s', exc)
            return False
        if outcome is AttachOutcome.READY:
            self._attached = True
            return True
        if outcome is not AttachOutcome.WAITING:
            _LOGGER.error('large segments storage not usable (%s); large segments will return '
                          'control / ls_engine_missing', outcome.value)
            self._consumer = MissingEngineStorage()
            self.active = False
            self._stop.set()
        return False

    def _run(self):
        while not self._stop.is_set():
            try:
                if self._attach():
                    if self._flags_synced:
                        self._release_held()
                    self.sweep()
                    if self._flags_synced:  # not before: empty flag storage would make every segment unreferenced
                        self._housekeeping.evict_unreferenced(self._referenced())
            except Exception:  # pylint: disable=broad-except
                _LOGGER.exception('large segments sweep failed')
            self._wake.wait(self._cfg.refresh_rate if self._attached else _ATTACH_RETRY)
            self._wake.clear()

    def sweep(self):
        """Enqueue a sync for every referenced segment (writer only; readers follow ``state.json``)."""
        if self._storage_role() is not Role.WRITER:
            return
        for name in self._referenced():
            self._syncer.request(name)

    def _storage_role(self):
        return self._storage.role() if hasattr(self._storage, 'role') else Role.WRITER
