"""Syncer: applying a push definition entry (SDK spec sec. 7.6), the slot coalescing and the failure backoff."""
import time

import pytest

from splitio.api.auth import AuthAPI
from splitio.api.client import HttpClient
from splitio.client.util import SdkMetadata
from splitio.auth import TokenSource
from splitio.large_segments.fetcher import Definition, LargeSegmentFetcher
from splitio.large_segments.quiet import NoTelemetry, quiet_client
from splitio.large_segments.memory import MemoryLargeSegmentStorage
from splitio.large_segments.syncer import (EMPTY, FAILED, LargeSegmentSyncer, NOT_READY, SKIPPED, UP_TO_DATE, UPDATED,
                                           _Slot)
from splitio.large_segments.types import Membership
from tests.large_segments.fake_backend import FakeBackend, sha

FILLER = ['f%03d' % i for i in range(60)]


def _file(backend, path, lines, fmt, **extra):
    data = ''.join(line + '\n' for line in lines).encode()
    backend.files[path] = data
    obj = {'u': '{{SDK_URL}}' + path, 'f': fmt, 'c': 0, 's': len(data), 'h': sha(data)}
    obj.update(extra)
    return obj


def _entry(backend, name, cn, keys, deltas=(), delay=0, kind='LS_NEW_DEFINITION'):
    """An ``ls[]`` entry: the RFD DTO, with files served by the fake backend."""
    entry = {'n': name, 't': kind, 'v': '2.0', 'cn': cn, 'i': delay}
    if kind == 'LS_NEW_DEFINITION':
        entry['sn'] = _file(backend, '/files/%s-%d.snap' % (name, cn), sorted(keys), 1, k=len(keys))
        entry['dl'] = [_file(backend, '/files/%s-%d-%d.delta' % (name, sc, tc), lines, 2, sc=sc, tc=tc)
                       for sc, tc, lines in deltas]
    return entry


def _rfd_requests(backend):
    return [r for r in backend.requests if '/v2/largeSegmentRFD/' in r]


@pytest.fixture
def env():
    backend = FakeBackend()
    http = quiet_client(HttpClient(1000, backend.url, backend.url, backend.url, backend.url))
    tokens = TokenSource(AuthAPI(http, 'sdk-key', SdkMetadata('1.0', 'host', '1.2.3.4'), NoTelemetry()))
    storage = MemoryLargeSegmentStorage(1000)
    syncer = LargeSegmentSyncer(LargeSegmentFetcher(http, tokens, 'sdk-key'), storage, rng=lambda: 0.0)
    backend.segments['ls'] = {'cn': 10, 'keys': ['a1', 'b2', 'c3'] + FILLER}
    assert syncer.sync_segment('ls').status == UPDATED   # local cn = 10
    del backend.requests[:]
    yield backend, storage, syncer
    syncer.stop(wait=False)
    backend.close()


# ---- syncer ------------------------------------------------------------------------------------------------------

def test_delta_window_in_the_notification_is_applied_without_an_rfd(env):
    backend, storage, syncer = env
    entry = _entry(backend, 'ls', 12, ['b2', 'c3', 'd4'] + FILLER, deltas=[(10, 11, ['-a1']), (11, 12, ['+d4'])])
    result = syncer.sync_segment('ls', definition=Definition(entry))
    assert (result.status, result.cn) == (UPDATED, 12)
    assert storage.contains('ls', b'a1') is Membership.NOT_IN
    assert storage.contains('ls', b'd4') is Membership.IN
    assert not _rfd_requests(backend)
    assert not any('.snap' in r for r in backend.requests)          # chain used, not the snapshot


def test_a_window_that_misses_the_local_cn_loads_the_snapshot_from_the_entry(env):
    backend, storage, syncer = env
    entry = _entry(backend, 'ls', 30, ['x1', 'y2'] + FILLER, deltas=[(25, 30, ['+x1'])])
    result = syncer.sync_segment('ls', definition=Definition(entry))
    assert (result.status, result.cn) == (UPDATED, 30)
    assert storage.contains('ls', b'x1') is Membership.IN
    assert storage.contains('ls', b'a1') is Membership.NOT_IN
    assert not _rfd_requests(backend)


def test_an_entry_not_newer_than_the_local_cn_is_ignored(env):
    backend, storage, syncer = env
    entry = _entry(backend, 'ls', 10, ['zz'] + FILLER)
    assert syncer.sync_segment('ls', definition=Definition(entry)).status == UP_TO_DATE
    assert storage.contains('ls', b'a1') is Membership.IN
    assert not backend.requests


def test_an_empty_entry_empties_the_segment(env):
    backend, storage, syncer = env
    entry = _entry(backend, 'ls', 20, [], kind='LS_EMPTY')
    assert syncer.sync_segment('ls', definition=Definition(entry)).status == EMPTY
    assert storage.contains('ls', b'a1') is Membership.NOT_IN
    assert not backend.requests


def test_a_stale_payload_that_waited_in_the_slot_falls_back_to_the_rfd(env):
    backend, storage, syncer = env
    backend.segments['ls'] = {'cn': 40, 'keys': ['q1'] + FILLER}
    entry = _entry(backend, 'ls', 30, ['x1'] + FILLER, deltas=[(25, 30, ['+x1'])])    # chain no longer fits cn 10
    result = syncer.sync_segment('ls', definition=Definition(entry), rechecked=True)
    assert (result.status, result.cn) == (UPDATED, 40)
    assert len(_rfd_requests(backend)) == 1


def test_a_payload_that_waited_in_the_slot_but_still_fits_is_applied(env):
    backend, storage, syncer = env
    entry = _entry(backend, 'ls', 11, ['b2', 'c3'] + FILLER, deltas=[(10, 11, ['-a1'])])
    assert syncer.sync_segment('ls', definition=Definition(entry), rechecked=True).status == UPDATED
    assert not _rfd_requests(backend)


def test_push_waits_a_random_delay_before_downloading(env):
    backend, storage, syncer = env
    waits = []
    syncer._rng = lambda: 0.5
    syncer._stop_event.wait = lambda delay: waits.append(delay) or False
    entry = _entry(backend, 'ls', 11, ['b2', 'c3'] + FILLER, deltas=[(10, 11, ['-a1'])], delay=4000)
    syncer.sync_segment('ls', definition=Definition(entry))
    assert waits == [2.0]                                              # 0.5 * 4000 ms


def test_rfd_triggered_syncs_never_wait(env):
    backend, storage, syncer = env
    waits = []
    syncer._stop_event.wait = lambda delay: waits.append(delay) or False
    backend.segments['ls'] = {'cn': 11, 'keys': ['b2', 'c3'] + FILLER, 'deltas': [(10, 11, ['-a1'])]}
    assert syncer.sync_segment('ls').status == UPDATED
    assert not waits


def test_stopping_during_the_push_delay_skips_the_sync(env):
    backend, storage, syncer = env
    entry = _entry(backend, 'ls', 11, ['b2', 'c3'] + FILLER, deltas=[(10, 11, ['-a1'])], delay=60000)
    syncer._rng = lambda: 0.99
    syncer._stop_event.set()
    started = time.time()
    assert syncer.sync_segment('ls', definition=Definition(entry)).status == SKIPPED
    assert time.time() - started < 5
    assert storage.contains('ls', b'a1') is Membership.IN


def test_request_keeps_only_the_newest_pending_payload(env):
    backend, storage, syncer = env
    old = Definition(_entry(backend, 'ls', 11, ['b2'] + FILLER))
    new = Definition(_entry(backend, 'ls', 13, ['b2'] + FILLER))
    syncer._slots['ls'] = slot = _Slot()
    slot.running = True
    syncer.request('ls', definition=new)
    syncer.request('ls', definition=old)       # older: must not replace the newer payload
    syncer.request('ls')                        # a plain trigger keeps the payload
    assert slot.pending and slot.pending_definition is new
    slot.running = False


# ---- scheduling: request / coalescing / backoff / stop ------------------------------------------------------------

def _wait_idle(syncer, name, timeout=10):
    deadline = time.time() + timeout
    while time.time() < deadline:
        with syncer._lock:
            slot = syncer._slots.get(name)
            if slot is not None and not slot.running:
                return
        time.sleep(0.01)
    raise AssertionError('syncer did not go idle')


def test_request_runs_a_sync_in_the_pool_and_reports_it(env):
    backend, storage, syncer = env
    results = []
    syncer._on_result = lambda name, result: results.append((name, result.status))
    backend.segments['ls'] = {'cn': 11, 'keys': ['b2', 'c3'] + FILLER, 'deltas': [(10, 11, ['-a1'])]}
    assert syncer.request('ls')
    _wait_idle(syncer, 'ls')
    assert results == [('ls', UPDATED)]
    assert syncer.counters['sync_updated'] == 1


def test_a_trigger_while_running_is_coalesced_into_one_follow_up(env):
    backend, storage, syncer = env
    syncer._slots['ls'] = slot = _Slot()
    slot.running = True
    assert syncer.request('ls', full=True)
    assert syncer.request('ls')
    assert slot.pending and slot.pending_full


def test_a_failed_sync_backs_the_segment_off_until_forced(env):
    backend, storage, syncer = env
    clock = [1000.0]
    syncer._clock = lambda: clock[0]
    syncer._rng = lambda: 1.0
    syncer._slots['ls'] = _Slot()
    syncer._record(syncer._slots['ls'], syncer._fetch_failure('ls', _fetch_error(500)))
    assert syncer.backoff_remaining('ls') > 0
    assert not syncer.request('ls')                  # backing off: nothing scheduled
    assert syncer.request('ls', respect_backoff=False)
    _wait_idle(syncer, 'ls')
    syncer._slots['ls'].next_attempt = 0.0
    assert syncer.backoff_remaining('nope') == 0.0


def _fetch_error(status, retry_after=None):
    from splitio.large_segments.fetcher import FetchError
    return FetchError('http_%d' % status, status=status, retry_after=retry_after)


def test_retry_after_extends_the_backoff(env):
    backend, storage, syncer = env
    clock = [0.0]
    syncer._clock = lambda: clock[0]
    syncer._rng = lambda: 0.0
    slot = _Slot()
    syncer._record(slot, syncer._fetch_failure('ls', _fetch_error(429, retry_after=90)))
    assert slot.failures == 1 and slot.next_attempt == 90
    syncer._record(slot, syncer._fetch_failure('ls', _fetch_error(404)))
    assert slot.failures == 2
    syncer._record(slot, type('R', (), {'status': UPDATED, 'retry_after': None})())
    assert slot.failures == 0 and slot.next_attempt == 0.0


def test_a_404_is_not_ready_and_other_errors_fail(env):
    _, _, syncer = env
    assert syncer._fetch_failure('ls', _fetch_error(404)).status == NOT_READY
    assert syncer._fetch_failure('ls', _fetch_error(500)).status == FAILED


def test_sync_segment_never_raises(env):
    from splitio.auth.core import AuthError
    backend, storage, syncer = env

    def boom(exc):
        def fetch(name, since):
            raise exc
        return fetch
    syncer._fetcher.fetch_definition = boom(AuthError('no token'))
    assert syncer.sync_segment('ls').reason == 'auth'
    syncer._fetcher.fetch_definition = boom(ValueError('bug'))
    assert syncer.sync_segment('ls').reason == 'unexpected'
    syncer._fetcher.fetch_definition = boom(_fetch_error(500))
    assert syncer.sync_segment('ls').status == FAILED


def test_a_failing_result_callback_does_not_break_the_sync(env):
    backend, storage, syncer = env

    def bad(name, result):
        raise RuntimeError('listener bug')
    syncer._on_result = bad
    backend.segments['ls'] = {'cn': 10, 'keys': ['a1', 'b2', 'c3'] + FILLER}
    assert syncer.sync_segment('ls').status == UP_TO_DATE


def test_request_after_stop_and_forget(env):
    backend, storage, syncer = env
    syncer._slots['ls'] = _Slot()
    syncer.forget('ls')
    assert 'ls' not in syncer._slots
    syncer.stop(wait=False)
    assert not syncer.request('ls')


def test_the_snapshot_is_rejected_when_the_format_is_unsupported(env):
    backend, storage, syncer = env
    entry = _entry(backend, 'ls', 30, ['x1'] + FILLER)
    entry['sn']['f'] = 9
    result = syncer.sync_segment('ls', definition=Definition(entry))
    assert result.status == FAILED and result.reason.startswith('format_unsupported')
    assert storage.contains('ls', b'a1') is Membership.IN


def test_a_snapshot_that_cannot_fit_is_refused_before_downloading(env):
    backend, storage, syncer = env
    big = _entry(backend, 'ls', 30, ['k%05d' % i for i in range(1500)])
    result = syncer.sync_segment('ls', definition=Definition(big))
    assert result.status == FAILED
    assert not any('.snap' in r for r in backend.requests)
