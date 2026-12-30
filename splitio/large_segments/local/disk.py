"""Disk storage over a disk engine (SDK spec sec. 4.2, sec. 8.0; local storage sec. 2-sec. 6).

One root (``storagePath``) holds ``layout.json``, ``LOCK``, ``state.json``, ``tmp/`` and ``segments/``. Every
update builds a NEW generation folder ``<cn>-<build>``; a committed store is never modified. ``state.json`` is the
only commit point. In a multi-process host one process (the *writer*, elected through ``LOCK``) syncs and writes;
the others (*readers*) open committed generations read-only and follow ``state.json`` (``seq``) by polling.
"""
import logging
import os
import random
import shutil
import threading
import time
import weakref
from datetime import datetime, timezone

from splitio.large_segments.engine import EngineError, FORMAT_PLAIN, Reason, VerifyLevel
from splitio.large_segments.keyrules import InvalidKey, parse_delta
from splitio.large_segments.local import fs
from splitio.large_segments.local.lock import WriterLock
from splitio.large_segments.registry import LargeSegmentRegistry, State
from splitio.large_segments.storage import (LargeSegmentConsumerStorage, LargeSegmentFileBasedStorage,
                                            LargeSegmentProducerStorage)
from splitio.large_segments.types import (ApplyOutcome, AttachOutcome, Membership, OpenOutcome, Role,
                                          SegmentClass, StorageInfo)

_LOGGER = logging.getLogger(__name__)

LAYOUT_VERSION = 1
POLL_INTERVAL = 1.0           # readers poll state.json at most once per second (sec. 6.5)
LOCK_RETRY_INTERVAL = 5.0     # readers retry LOCK every 5 s plus jitter (sec. 6.2)
EVICTION_GRACE = 600.0        # an unreferenced segment is deleted after 10 minutes (sec. 6.7)
BUILT_BYTES_PER_KEY = 64      # rough on-disk bytes per key, used for the free-space estimate (sec. 4)

_INSTANCES = weakref.WeakSet()


def _now():
    return datetime.now(timezone.utc).strftime('%Y-%m-%dT%H:%M:%SZ')


def _parse_ts(value):
    try:
        return datetime.strptime(value, '%Y-%m-%dT%H:%M:%SZ').replace(tzinfo=timezone.utc).timestamp()
    except (TypeError, ValueError):
        return 0.0


def _after_fork_in_child():
    for instance in list(_INSTANCES):
        instance._reset_after_fork()  # pylint: disable=protected-access


if hasattr(os, 'register_at_fork'):
    os.register_at_fork(after_in_child=_after_fork_in_child)


class DiskLargeSegmentStorage(LargeSegmentConsumerStorage, LargeSegmentProducerStorage,
                              LargeSegmentFileBasedStorage):
    """Large segments on disk through a ``LargeSegmentDiskEngine``."""

    def __init__(self, root, engine, full_check_interval=3600, verification='full', min_free_disk_bytes=0,
                 created_by='python-client', corruption_listener=None):
        """
        :param corruption_listener: ``callback(name)`` run (writer only) after a segment was dropped as corrupt,
            so the syncer can schedule a full resync (sec. 5.5).
        """
        self._root = os.path.abspath(root)
        self._engine = engine
        self._full_check_interval = full_check_interval
        self._verification = verification
        self._min_free = min_free_disk_bytes
        self._created_by = created_by
        self._corruption_listener = corruption_listener
        self._role_callbacks = []
        self._env_id = None
        self._disabled = False
        self.counters = {'ls_lock_replaced': 0, 'ls_undeleted_generations': 0, 'ls_corrupt_dropped': 0,
                         'ls_state_commits': 0}
        self._init_runtime_state()
        _INSTANCES.add(self)

    def _init_runtime_state(self):
        self._pid = os.getpid()
        self._registry = LargeSegmentRegistry(on_error=self._on_read_error)
        self._lock = WriterLock(os.path.join(self._root, 'LOCK'))
        self._role = None
        self._attached = False
        self._state = {'seq': 0, 'segments': {}}
        self._state_lock = threading.RLock()
        self._seg_locks = {}
        self._seg_locks_guard = threading.Lock()
        self._opened = {}            # name -> (cn, build) of the generation the registry serves (reader bookkeeping)
        self._unreferenced = {}      # name -> first time seen unreferenced (eviction grace)
        self._stop = threading.Event()
        self._thread = None
        self._last_seq_seen = None
        self._next_lock_try = 0.0
        self._ready_logged = False

    # ---- paths -----------------------------------------------------------------------------------------------

    def _p(self, *parts):
        return os.path.join(self._root, *parts)

    def _seg_dir(self, name):
        return self._p('segments', fs.segment_dirname(name))

    def _gen_dir(self, name, cn, build):
        return os.path.join(self._seg_dir(name), fs.generation_dirname(cn, build))

    # ---- FileBasedStorage: open / attach / role ---------------------------------------------------------------

    def open(self):
        if self._pid != os.getpid() and self._role is None and self._env_id is None:
            # built before a fork that bypassed the at-fork hook (uWSGI) and never opened (preforked factory): this
            # process starts clean. Without it the first read would see a "forked" process and reopen the root,
            # losing the lock to this process's own descriptor.
            self._reset_after_fork()
        supported, kind = fs.filesystem_type(self._root)
        if not supported:
            _LOGGER.error('largeSegments.storagePath %s is on an unsupported filesystem (%s): network and FUSE '
                          'filesystems are rejected; large segments are disabled', self._root, kind)
            self._disabled = True
            return OpenOutcome.UNSUPPORTED_FILESYSTEM
        try:
            os.makedirs(self._root, mode=0o700, exist_ok=True)
            if not os.path.isdir(self._root):
                raise NotADirectoryError(self._root)
            names = set(os.listdir(self._root))
            if names and 'layout.json' not in names and 'LOCK' not in names:
                _LOGGER.error('largeSegments.storagePath %s is not empty and is not a large segments root '
                              '(no layout.json or LOCK): refusing to use it', self._root)
                self._disabled = True
                return OpenOutcome.FOREIGN_DIRECTORY
            writer = self._lock.try_acquire()
        except OSError as exc:
            _LOGGER.error('largeSegments.storagePath %s: %s; large segments are disabled', self._root, exc)
            self._disabled = True
            return OpenOutcome.ERROR
        self._role = Role.WRITER if writer else Role.READER
        _LOGGER.info('large segments root %s: role=%s', self._root, self._role.value)
        return OpenOutcome.WRITER if writer else OpenOutcome.READER

    def role(self):
        return self._role

    def set_corruption_listener(self, listener):
        """``callback(name)`` run (writer only) after a segment was dropped as corrupt, so a full resync is scheduled."""
        self._corruption_listener = listener

    def on_role_change(self, callback):
        self._role_callbacks.append(callback)

    @property
    def disabled(self):
        return self._disabled

    def attach(self, env_id):
        self._env_id = env_id
        if self._disabled or self._role is None:
            return AttachOutcome.WAITING
        outcome = self._attach_writer() if self._role is Role.WRITER else self._attach_reader()
        self._start_thread()
        return outcome

    # ---- writer startup (sec. 5.1 steps 2-6) ----------------------------------------------------------------------

    def _attach_writer(self):
        outcome = AttachOutcome.READY
        layout_path = self._p('layout.json')
        try:
            layout = fs.read_json(layout_path)
        except ValueError:
            layout = {}
        if layout is None:
            others = set(os.listdir(self._root)) - {'LOCK', 'layout.json.tmp'}
            if others:
                _LOGGER.error('largeSegments.storagePath %s holds files but no layout.json: refusing to use it',
                              self._root)
                self._disabled = True
                return AttachOutcome.WAITING
            self._write_layout()
        elif layout.get('layoutVersion') != LAYOUT_VERSION:
            _LOGGER.warning('large segments layout version %s is not supported: wiping segments', layout.get('layoutVersion'))
            self._wipe_segments()
            self._write_layout()
            outcome = AttachOutcome.LAYOUT_MISMATCH
        elif layout.get('envId') != self._env_id:
            _LOGGER.warning('large segments root belongs to another environment: wiping segments')
            self._wipe_segments()
            self._write_layout()
            outcome = AttachOutcome.FOREIGN_ENVIRONMENT
        os.makedirs(self._p('segments'), exist_ok=True)
        shutil.rmtree(self._p('tmp'), ignore_errors=True)
        os.makedirs(self._p('tmp'), exist_ok=True)
        self._load_state_as_writer()
        self._attached = True
        return outcome

    def _write_layout(self):
        fs.atomic_write_json(self._p('layout.json'), {
            'layoutVersion': LAYOUT_VERSION, 'envId': self._env_id,
            'createdBy': self._created_by, 'createdAt': _now()})

    def _wipe_segments(self):
        shutil.rmtree(self._p('segments'), ignore_errors=True)
        os.makedirs(self._p('segments'), exist_ok=True)
        with self._state_lock:
            self._state = {'seq': self._state.get('seq', 0), 'segments': {}}
        self._commit(lambda segments: segments.clear())

    def _load_state_as_writer(self):
        started = time.time()
        try:
            doc = fs.read_json(self._p('state.json'))
        except ValueError as exc:
            _LOGGER.error('large segments state.json unreadable (%s): every segment is Corrupt{state_unreadable}', exc)
            self._wipe_segments()
            doc = {'seq': 0, 'segments': {}}
        if doc is None:
            doc = {'seq': 0, 'segments': {}}
        with self._state_lock:
            self._state = {'seq': int(doc.get('seq', 0)), 'segments': dict(doc.get('segments', {}))}
        corrupt = []
        for name, entry in list(self._state['segments'].items()):
            cls, reason = self._classify(name, entry)
            self._log_inventory(name, entry, cls, reason, started)
            if cls is SegmentClass.CORRUPT:
                corrupt.append(name)
        if corrupt:
            self._drop_entries(corrupt)
        self._gc()

    def _classify(self, name, entry):
        """Quick startup classification (sec. 5.2, sec. 5.4); on success publishes the generation to the registry."""
        try:
            cn = int(entry['cn'])
            keys = int(entry.get('keys', 0))
        except (KeyError, TypeError, ValueError):
            return SegmentClass.CORRUPT, 'entry_unreadable'
        store = entry.get('store')
        if not store:
            if keys == 0:
                self._registry.publish_empty(name, cn)
                self._opened[name] = (cn, None)
                return SegmentClass.EMPTY, ''
            return SegmentClass.CORRUPT, 'entry_unreadable'
        if store.get('engine') != self._engine.name() or store.get('engineVersion') != self._engine.version():
            return SegmentClass.CORRUPT, 'engine_version'
        build = store.get('build')
        directory = self._gen_dir(name, cn, build)
        if not os.path.isdir(directory):
            return SegmentClass.CORRUPT, 'store_missing'
        if self._opened.get(name) == (cn, build):
            # Already open in this process (a reader promoted to writer, sec. 6.2): check through the open handle and
            # keep it. Opening the directory again is refused by some stores (LMDB) and would read as corruption.
            result = self._registry.verify(name, VerifyLevel.QUICK)
            if result is not None:
                if not result.valid:
                    return SegmentClass.CORRUPT, 'engine_check_failed: %s' % (result.detail or result.reason)
                return SegmentClass.VALID, ''
        result = self._engine.verify(directory, VerifyLevel.QUICK)
        if not result.valid:
            return SegmentClass.CORRUPT, 'engine_check_failed: %s' % (result.detail or result.reason)
        try:
            handle = self._engine.open(directory)
        except EngineError as exc:
            return SegmentClass.CORRUPT, 'engine_check_failed: %s' % exc
        self._registry.publish(name, handle, cn, keys)
        self._opened[name] = (cn, build)
        return SegmentClass.VALID, ''

    def _log_inventory(self, name, entry, cls, reason, started):
        _LOGGER.info('large segment %s: class=%s cn=%s keys=%s engine=%s %s(%.0f ms)', name, cls.value,
                     entry.get('cn'), entry.get('keys'), (entry.get('store') or {}).get('engine', '-'),
                     ('reason=%s ' % reason) if reason else '', (time.time() - started) * 1000)

    def _gc(self):
        """Delete everything under ``segments/`` that ``state.json`` does not reference (sec. 5.1 step 6)."""
        expected = {}
        for name, entry in self._state['segments'].items():
            store = entry.get('store')
            expected[fs.segment_dirname(name)] = (
                fs.generation_dirname(int(entry['cn']), store['build']) if store else None)
        base = self._p('segments')
        try:
            present = os.listdir(base)
        except OSError:
            return
        for seg in present:
            path = os.path.join(base, seg)
            if seg not in expected:
                self._delete(path)
                continue
            keep = expected[seg]
            for gen in os.listdir(path):
                if gen != keep:
                    self._delete(os.path.join(path, gen))

    def _delete(self, path):
        try:
            shutil.rmtree(path)
        except OSError as exc:
            self.counters['ls_undeleted_generations'] += 1
            _LOGGER.warning('large segments: could not delete %s yet (%s); will retry on a later pass', path, exc)

    # ---- state.json commits -----------------------------------------------------------------------------------

    def _commit(self, mutate):
        """Apply ``mutate(segments_dict)``, bump ``seq`` and write ``state.json`` atomically. Writer only."""
        with self._state_lock:
            segments = {k: dict(v) for k, v in self._state['segments'].items()}
            mutate(segments)
            doc = {'seq': self._state['seq'] + 1, 'updatedAt': _now(), 'segments': segments}
            fs.atomic_write_json(self._p('state.json'), doc)
            self._state = {'seq': doc['seq'], 'segments': segments}
            self.counters['ls_state_commits'] += 1

    def _drop_entries(self, names):
        def mutate(segments):
            for n in names:
                segments.pop(n, None)
        self._commit(mutate)
        for n in names:
            self._registry.remove(n)
            self._opened.pop(n, None)
            self._delete(self._seg_dir(n))

    # ---- consumer ---------------------------------------------------------------------------------------------

    def contains(self, segment_name, key):
        if self._pid != os.getpid():
            self._reset_after_fork()          # backstop for runtimes that bypass the fork hook (sec. 6.2)
        if self._disabled or self._role is None:
            return Membership.NOT_READY
        return self._registry.lookup(segment_name, key)

    def _on_read_error(self, name, entry, exc):
        """Runtime corruption (sec. 5.5). Writer: drop the segment and resync. Reader: wait for a new generation."""
        self.counters['ls_corrupt_dropped'] += 1
        cn_build = self._opened.get(name)
        self._registry.mark(name, State.CORRUPT)
        if self._role is Role.WRITER:
            try:
                self._drop_entries([name])
            except OSError as os_exc:
                _LOGGER.error('large segment %s: could not drop corrupt store: %s', name, os_exc)
            if self._corruption_listener is not None:
                self._corruption_listener(name)
        else:
            self._opened[name] = ('corrupt',) + (cn_build or ())

    # ---- producer ---------------------------------------------------------------------------------------------

    def change_number(self, segment_name):
        return self._registry.change_number(segment_name)

    def segment_names(self):
        return self._registry.names()

    def accepted_formats(self):
        return list(self._engine.accepted_formats())

    def _writer_guard(self):
        if self._role is not Role.WRITER or not self._attached or self._disabled:
            return ApplyOutcome.error('not_writer')
        return None

    def preflight_snapshot(self, segment_name, keys, download_bytes):
        refused = self._writer_guard()
        if refused:
            return refused
        need = download_bytes + keys * BUILT_BYTES_PER_KEY + self._min_free
        if fs.free_bytes(self._root) < need:
            _LOGGER.error('large segment %s: not enough free disk (need ~%d bytes): skipping update', segment_name, need)
            return ApplyOutcome.disk_full()
        return None

    def apply_snapshot(self, segment_name, snapshot):
        refused = self._writer_guard()
        if refused:
            return refused
        if snapshot.format != FORMAT_PLAIN:
            return ApplyOutcome.invalid('format_unsupported')  # `sa` adoption (f=3) is not implemented
        work = self._new_work_dir()
        try:
            try:
                built = self._engine.build_from_snapshot(work, snapshot.data)
            except EngineError as exc:
                return self._engine_failure(exc)
            if built.keys != snapshot.k:
                return ApplyOutcome.invalid('count_mismatch: got %d, expected %d' % (built.keys, snapshot.k))
            return self._install(segment_name, work, snapshot.cn, built.keys, verified=True)
        finally:
            shutil.rmtree(work, ignore_errors=True)

    def apply_delta_chain(self, segment_name, hops, target_cn):
        refused = self._writer_guard()
        if refused:
            return refused
        entry = self._registry.entry(segment_name)
        state_entry = self._state['segments'].get(segment_name)
        if entry is None or entry.state is not State.VALID or not state_entry or not state_entry.get('store'):
            return ApplyOutcome.error('no_base_generation')
        if not self.ensure_fresh(segment_name):
            return ApplyOutcome.invalid('base_corrupt')
        state_entry = self._state['segments'].get(segment_name)
        if not state_entry:
            return ApplyOutcome.invalid('base_corrupt')
        base_dir = self._gen_dir(segment_name, int(state_entry['cn']), state_entry['store']['build'])
        need = fs.tree_size(base_dir) + self._min_free
        if fs.free_bytes(self._root) < need:
            return ApplyOutcome.disk_full()
        work = self._new_work_dir()
        try:
            try:
                parsed = (parse_delta(hop.ops) for hop in hops)
                applied = self._engine.apply_delta(base_dir, work, parsed)
            except InvalidKey as exc:
                return ApplyOutcome.invalid('delta_invalid: %s' % exc)
            except EngineError as exc:
                return self._engine_failure(exc)
            keys = int(state_entry.get('keys', 0)) + applied.keys_delta
            return self._install(segment_name, work, target_cn, keys, verified=False)
        finally:
            shutil.rmtree(work, ignore_errors=True)

    def set_empty(self, segment_name, cn):
        refused = self._writer_guard()
        if refused:
            return refused
        previous = self._state['segments'].get(segment_name)
        stamp = _now()
        self._commit(lambda s: s.__setitem__(segment_name, {'cn': cn, 'keys': 0, 'updatedAt': stamp}))
        self._registry.publish_empty(segment_name, cn)
        self._opened[segment_name] = (cn, None)
        if previous and previous.get('store'):
            self._delete(self._gen_dir(segment_name, int(previous['cn']), previous['store']['build']))
        return ApplyOutcome.ok(cn, 0)

    def remove(self, segment_name):
        if self._role is not Role.WRITER or not self._attached:
            return
        if segment_name in self._state['segments']:
            self._drop_entries([segment_name])
        else:
            self._registry.remove(segment_name)

    def _engine_failure(self, exc):
        if exc.reason is Reason.DISK_FULL:
            return ApplyOutcome.disk_full(str(exc))
        if exc.reason in (Reason.SNAPSHOT_INVALID, Reason.DELTA_INVALID, Reason.COUNT_MISMATCH):
            return ApplyOutcome.invalid(str(exc))
        return ApplyOutcome.error(str(exc))

    def _new_work_dir(self):
        path = self._p('tmp', '%016x' % random.getrandbits(64))
        os.makedirs(path)
        return path

    def _install(self, name, work, cn, keys, verified):
        """Rename the built store into place, commit ``state.json``, swap the registry, delete the old generation."""
        previous = self._state['segments'].get(name)
        prev_store = previous.get('store') if previous else None
        build = 1
        if previous and int(previous['cn']) == cn:
            build = (prev_store or {}).get('build', 0) + 1
        seg_dir = self._seg_dir(name)
        target = self._gen_dir(name, cn, build)
        try:
            os.makedirs(seg_dir, exist_ok=True)
            os.rename(work, target)
            fs.fsync_dir(seg_dir)
            handle = self._engine.open(target)
        except (OSError, EngineError) as exc:
            shutil.rmtree(target, ignore_errors=True)
            return ApplyOutcome.error('install_failed: %s' % exc)
        stamp = _now()
        verified_at = stamp if verified else (previous or {}).get('verifiedAt', stamp)
        entry = {'cn': cn, 'keys': keys, 'updatedAt': stamp, 'verifiedAt': verified_at,
                 'store': {'engine': self._engine.name(), 'engineVersion': self._engine.version(), 'build': build}}
        try:
            self._commit(lambda s: s.__setitem__(name, entry))
        except OSError as exc:
            handle.close()
            shutil.rmtree(target, ignore_errors=True)
            return ApplyOutcome.error('commit_failed: %s' % exc)
        self._registry.publish(name, handle, cn, keys)
        self._opened[name] = (cn, build)
        if previous:
            old = self._gen_dir(name, int(previous['cn']), prev_store['build']) if prev_store else None
            if old and old != target:
                self._delete(old)
        return ApplyOutcome.ok(cn, keys)

    # ---- verification -----------------------------------------------------------------------------------------

    def info(self, segment_name):
        entry = self._state['segments'].get(segment_name)
        if not entry:
            return None
        store = entry.get('store') or {}
        return StorageInfo(store.get('engine'), store.get('engineVersion'), entry.get('cn'), store.get('build'),
                           entry.get('keys'), entry.get('verifiedAt'),
                           SegmentClass.VALID if store else SegmentClass.EMPTY)

    def verify(self, segment_name, level):
        entry = self._state['segments'].get(segment_name)
        if not entry or not entry.get('store'):
            from splitio.large_segments.engine import verify_corrupt
            return verify_corrupt(Reason.MISSING, 'no committed generation')
        cn, build = int(entry['cn']), entry['store']['build']
        if self._opened.get(segment_name) == (cn, build):
            result = self._registry.verify(segment_name, level)   # the generation is open here: never open it again
            if result is not None:
                return result
        return self._engine.verify(self._gen_dir(segment_name, cn, build), level)

    def _seg_lock(self, name):
        with self._seg_locks_guard:
            return self._seg_locks.setdefault(name, threading.Lock())

    def ensure_fresh(self, segment_name):
        """Full check, at most once per ``fullCheckInterval`` and once at a time per segment (sec. 5.4)."""
        if self._verification != 'full':
            return True
        with self._seg_lock(segment_name):          # per-segment dedup: a second caller waits, then finds it fresh
            entry = self._state['segments'].get(segment_name)
            if not entry or not entry.get('store'):
                return True
            if time.time() - _parse_ts(entry.get('verifiedAt')) < self._full_check_interval:
                return True
            result = self.verify(segment_name, VerifyLevel.FULL)
            if result.valid and result.keys == entry.get('keys'):
                stamp = _now()

                def mark(segments):
                    if segment_name in segments and segments[segment_name].get('cn') == entry['cn']:
                        segments[segment_name]['verifiedAt'] = stamp
                self._commit(mark)
                return True
            _LOGGER.error('large segment %s: full check failed (%s); dropping it', segment_name,
                          result.detail if not result.valid else 'count %s != %s' % (result.keys, entry.get('keys')))
            self.counters['ls_corrupt_dropped'] += 1
            self._registry.mark(segment_name, State.CORRUPT)
            self._drop_entries([segment_name])
            return False

    def full_check_pass(self):
        """Background pass: ``ensure_fresh`` for every segment. Returns the names that failed."""
        failed = []
        for name in sorted(self._registry.names()):
            if self._stop.is_set() or self._role is not Role.WRITER:
                break
            if not self.ensure_fresh(name):
                failed.append(name)
                if self._corruption_listener is not None:
                    self._corruption_listener(name)
        return failed

    # ---- eviction ---------------------------------------------------------------------------------------------

    def evict_unreferenced(self, referenced, grace=EVICTION_GRACE):
        """Remove segments no flag references once they stay unreferenced for ``grace`` seconds (sec. 5.1 step 9, sec. 6.7)."""
        if self._role is not Role.WRITER or not self._attached:
            return []
        now = time.time()
        evicted = []
        for name in list(self._state['segments']):
            if name in referenced:
                self._unreferenced.pop(name, None)
                continue
            since = self._unreferenced.setdefault(name, now)
            if now - since >= grace:
                self._drop_entries([name])
                self._unreferenced.pop(name, None)
                evicted.append(name)
        for name in list(self._unreferenced):
            if name not in self._state['segments']:
                del self._unreferenced[name]
        return evicted

    # ---- background loop: reader following, lock retry, lock-replaced check, full check -----------------------

    def _start_thread(self):
        if self._thread is not None and self._thread.is_alive():
            return
        self._stop.clear()
        self._thread = threading.Thread(target=self._loop, name='ls-local-storage', daemon=True)
        self._thread.start()

    def _loop(self):
        full_check_done = False
        while not self._stop.wait(POLL_INTERVAL):
            try:
                if self._role is Role.READER:
                    self._reader_tick()
                elif self._role is Role.WRITER:
                    self._writer_tick()
                    if not full_check_done and self._verification == 'full' and self._attached:
                        full_check_done = True
                        self.full_check_pass()
            except Exception:  # pylint: disable=broad-except
                _LOGGER.error('large segments local storage loop failed', exc_info=True)

    def _writer_tick(self):
        if not self._lock.still_held():
            self.counters['ls_lock_replaced'] += 1
            _LOGGER.error('large segments LOCK was deleted or replaced: stepping down to reader')
            self._lock.release()
            self._set_role(Role.READER)
            self._opened = {}
            self._registry.close_all()
            self._last_seq_seen = None

    def _reader_tick(self):
        now = time.time()
        if now >= self._next_lock_try:
            self._next_lock_try = now + LOCK_RETRY_INTERVAL + random.uniform(0, 1.5)
            if self._lock.try_acquire():
                self._become_writer()
                return
        self._follow_state()

    def _become_writer(self):
        _LOGGER.info('large segments: lock acquired, taking over as writer')
        try:
            self._attach_writer()
        except OSError as exc:
            _LOGGER.error('large segments takeover failed: %s', exc)
            self._lock.release()
            return
        self._set_role(Role.WRITER)

    def _set_role(self, role):
        self._role = role
        for callback in list(self._role_callbacks):
            try:
                callback(role)
            except Exception:  # pylint: disable=broad-except
                _LOGGER.error('large segments role callback failed', exc_info=True)

    # ---- reader (sec. 6.3, sec. 6.5) ----------------------------------------------------------------------------------

    def _attach_reader(self):
        if not self._validate_layout_as_reader():
            return AttachOutcome.WAITING if not self._disabled else AttachOutcome.FOREIGN_ENVIRONMENT
        self._follow_state(force=True)
        self._attached = True
        return AttachOutcome.READY

    def _validate_layout_as_reader(self):
        try:
            layout = fs.read_json(self._p('layout.json'))
        except ValueError:
            return False
        if layout is None:
            return False
        if layout.get('envId') != self._env_id:
            _LOGGER.error('large segments root %s belongs to another environment (one root per environment): '
                          'large segments are disabled in this process', self._root)
            self._disabled = True
            return False
        return layout.get('layoutVersion') == LAYOUT_VERSION

    def _follow_state(self, force=False):
        if not self._attached and not force:
            if self._validate_layout_as_reader():
                self._attached = True
            else:
                return
        try:
            doc = fs.read_json(self._p('state.json'))
        except ValueError:
            return  # wait for the writer to rewrite it
        if doc is None or (not force and doc.get('seq') == self._last_seq_seen):
            return
        self._last_seq_seen = doc.get('seq')
        if not self._validate_layout_as_reader():
            return
        segments = doc.get('segments', {})
        for name in list(self._registry.all_names()):
            if name not in segments:
                self._registry.remove(name)
                self._opened.pop(name, None)
        for name, entry in segments.items():
            self._reader_sync_segment(name, entry)
        with self._state_lock:
            self._state = {'seq': doc.get('seq', 0), 'segments': dict(segments)}

    def _reader_sync_segment(self, name, entry):
        store = entry.get('store')
        wanted = (int(entry['cn']), store.get('build') if store else None)
        if self._opened.get(name) == wanted:
            return
        if self._opened.get(name, (None,))[0] == 'corrupt' and self._opened[name][1:] == wanted:
            return
        cls, reason = self._classify(name, entry)   # read-only quick classification; never repairs
        if cls is SegmentClass.CORRUPT:
            _LOGGER.error('large segment %s: reader could not open it (%s); ls_not_ready until a new generation', name, reason)
            self._registry.mark(name, State.CORRUPT)
            self._opened[name] = ('corrupt',) + wanted

    # ---- lifecycle --------------------------------------------------------------------------------------------

    def _reset_after_fork(self):
        """Child after ``fork()``: abandon the inherited lock and handles (never close or unlock them) and re-elect."""
        if self._pid == os.getpid():
            return
        _LOGGER.debug('large segments: fork detected, abandoning inherited lock and handles')
        env_id, disabled = self._env_id, self._disabled
        self._lock.abandon_if_forked()
        stop = self._stop
        stop.set()
        self._init_runtime_state()
        self._env_id = env_id
        if disabled:
            self._disabled = True
            return
        if env_id is not None:
            # the heavy work (lock election, classification) runs off the fork hook, on the new thread
            self._reinit_pending = True
            self._thread = threading.Thread(target=self._reinit, name='ls-local-storage-init', daemon=True)
            self._thread.start()

    def _reinit(self):
        try:
            outcome = self.open()
            if outcome in (OpenOutcome.WRITER, OpenOutcome.READER):
                self.attach(self._env_id)
                if self._role is Role.WRITER:
                    self._set_role(Role.WRITER)
        except Exception:  # pylint: disable=broad-except
            _LOGGER.error('large segments re-initialisation after fork failed', exc_info=True)

    def close(self):
        self._stop.set()
        thread = self._thread
        if thread is not None and thread is not threading.current_thread() and self._pid == os.getpid():
            thread.join(timeout=5)
        self._registry.close_all()
        self._lock.release()
