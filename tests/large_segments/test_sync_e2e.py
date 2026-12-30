"""End-to-end (small) tests: fake backend -> fetcher -> syncer -> storage -> matcher / evaluator."""
import time

import pytest

from splitio.api.client import HttpClient
from splitio.api.auth import AuthAPI
from splitio.client.util import SdkMetadata
from splitio.auth import TokenSource
from splitio.large_segments.fetcher import LargeSegmentFetcher
from splitio.large_segments.quiet import NoTelemetry, quiet_client
from splitio.large_segments.memory import MemoryLargeSegmentStorage
from splitio.large_segments.syncer import LargeSegmentSyncer, UPDATED, UP_TO_DATE, EMPTY, NOT_READY, FAILED
from splitio.large_segments.types import Membership
from tests.large_segments.fake_backend import FakeBackend, fake_jwt


FILLER = ['f%03d' % i for i in range(60)]   # keeps small deltas under the 0.3 size rule


@pytest.fixture
def env():
    backend = FakeBackend()
    http = quiet_client(HttpClient(1000, backend.url, backend.url, backend.url, backend.url))
    tokens = TokenSource(AuthAPI(http, 'sdk-key', SdkMetadata('1.0', 'host', '1.2.3.4'), NoTelemetry()))
    fetcher = LargeSegmentFetcher(http, tokens, 'sdk-key')
    storage = MemoryLargeSegmentStorage(1000)
    syncer = LargeSegmentSyncer(fetcher, storage, rng=lambda: 0.0)
    yield backend, storage, syncer, tokens
    syncer.stop(wait=False)
    backend.close()


def test_snapshot_then_delta_chain_then_304(env):
    backend, storage, syncer, _ = env
    backend.segments['ls'] = {'cn': 10, 'keys': ['a1', 'b2', 'c3'] + FILLER}
    assert syncer.sync_segment('ls').status == UPDATED
    assert storage.contains('ls', b'a1') is Membership.IN
    assert storage.contains('ls', b'zz') is Membership.NOT_IN
    assert syncer.sync_segment('ls').status == UP_TO_DATE

    backend.segments['ls'] = {'cn': 12, 'keys': ['b2', 'c3', 'd4'] + FILLER,
                              'deltas': [(10, 11, ['-a1']), (11, 12, ['+d4'])]}
    result = syncer.sync_segment('ls')
    assert (result.status, result.cn) == (UPDATED, 12)
    assert storage.contains('ls', b'a1') is Membership.NOT_IN
    assert storage.contains('ls', b'd4') is Membership.IN
    assert not any('.txt' in r and '-12.txt' in r for r in backend.requests[-6:])  # chain used, not the snapshot


def test_broken_chain_falls_back_to_snapshot(env):
    backend, storage, syncer, _ = env
    backend.segments['ls'] = {'cn': 10, 'keys': ['a1', 'b2'] + FILLER}
    syncer.sync_segment('ls')
    backend.segments['ls'] = {'cn': 12, 'keys': ['b2', 'z9'] + FILLER, 'deltas': [(10, 12, ['+zz', '-b2'])]}  # out of order
    result = syncer.sync_segment('ls')
    assert result.status == UPDATED
    assert storage.contains('ls', b'z9') is Membership.IN and storage.contains('ls', b'a1') is Membership.NOT_IN


def test_empty_and_not_ready(env):
    backend, storage, syncer, _ = env
    backend.empty.add('e')
    assert syncer.sync_segment('e').status == EMPTY
    assert storage.contains('e', b'x') is Membership.NOT_IN
    assert syncer.sync_segment('missing').status == NOT_READY
    assert storage.contains('missing', b'x') is Membership.NOT_READY


def test_hash_mismatch_is_rejected(env):
    backend, storage, syncer, _ = env
    backend.segments['ls'] = {'cn': 3, 'keys': ['a', 'b']}
    syncer.sync_segment('x')  # no-op, warms nothing
    backend.corrupt_paths.add('/files/ls-3.txt')
    result = syncer.sync_segment('ls')
    assert result.status == FAILED and result.reason == 'hash_mismatch'
    assert storage.contains('ls', b'a') is Membership.NOT_READY


def test_reauth_once_on_401(env):
    backend, storage, syncer, tokens = env
    backend.segments['ls'] = {'cn': 3, 'keys': ['a']}
    tokens.current()
    backend.bad_auth_once = True
    assert syncer.sync_segment('ls').status == UPDATED


def test_capacity_exceeded_over_cap(env):
    backend, storage, syncer, _ = env
    backend.segments['big'] = {'cn': 1, 'keys': ['k%04d' % i for i in range(1001)]}
    assert syncer.sync_segment('big').status == FAILED
    assert storage.contains('big', b'k0001') is Membership.CAPACITY_EXCEEDED


def test_request_coalesces_and_backs_off(env):
    backend, storage, syncer, _ = env
    assert syncer.request('missing')
    deadline = time.time() + 5
    while syncer.backoff_remaining('missing') == 0 and time.time() < deadline:
        time.sleep(0.01)
    assert syncer.counters['sync_ls_not_ready'] >= 1


def test_update_log_describes_what_was_done(env, caplog):
    backend, storage, syncer, _ = env
    caplog.set_level('INFO', logger='splitio.large_segments.syncer')
    backend.segments['ls'] = {'cn': 10, 'keys': ['a1', 'b2', 'c3'] + FILLER}
    syncer.sync_segment('ls')
    backend.segments['ls'] = {'cn': 12, 'keys': ['b2', 'c3', 'd4'] + FILLER,
                              'deltas': [(10, 11, ['-a1']), (11, 12, ['+d4'])]}
    syncer.sync_segment('ls')
    backend.segments['ls'] = {'cn': 14, 'keys': ['b2', 'z9'] + FILLER, 'deltas': [(12, 14, ['+zz', '-b2'])]}  # out of order
    syncer.sync_segment('ls')
    lines = [r.getMessage() for r in caplog.records if 'updated via' in r.getMessage()]
    assert 'updated via snapshot, cn none -> 10, 63 keys; downloaded' in lines[0]
    assert 'updated via delta chain (2 hops), cn 10 -> 12, 63 keys; downloaded' in lines[1] and 'in 2 files' in lines[1]
    assert 'updated via snapshot, cn 12 -> 14' in lines[2] and '[delta chain failed:' in lines[2]
    assert all('applied in' in line and 'total' in line for line in lines)


def _chain_requests(backend):
    return [p for p in backend.requests if p.endswith('.delta')]


def test_size_rule_over_threshold_loads_snapshot(env):
    backend, storage, syncer, _ = env
    backend.segments['ls'] = {'cn': 10, 'keys': ['a1', 'b2', 'c3', 'd4']}
    syncer.sync_segment('ls')
    backend.segments['ls'] = {'cn': 11, 'keys': ['a1', 'b2', 'c3', 'e5'], 'deltas': [(10, 11, ['+e5', '-d4'])]}
    assert syncer.sync_segment('ls').status == UPDATED          # 10 B of delta vs a 15 B snapshot: ratio > 0.3
    assert not _chain_requests(backend)
    assert storage.contains('ls', b'e5') is Membership.IN and storage.contains('ls', b'd4') is Membership.NOT_IN


def test_size_rule_at_the_limit_uses_the_chain(env):
    backend, storage, syncer, _ = env
    keys = ['k%03d' % i for i in range(20)]                       # 100 B snapshot
    backend.segments['ls'] = {'cn': 10, 'keys': keys}
    syncer.sync_segment('ls')
    lines = ['+n%02d' % i for i in range(6)]                      # 6 x 5 B = 30 B: ratio exactly 0.3
    backend.segments['ls'] = {'cn': 11, 'keys': keys + [l[1:] for l in lines], 'deltas': [(10, 11, lines)]}
    assert syncer.sync_segment('ls').status == UPDATED
    assert len(_chain_requests(backend)) == 1


def test_window_starts_at_the_hop_matching_the_local_cn():
    # the backend sends a window of recent hops; hops before the SDK's cn are ignored
    from splitio.large_segments.fetcher import Definition
    dto = {'n': 'ls', 't': 'LS_NEW_DEFINITION', 'v': '2.0', 'cn': 12,
           'sn': {'u': 'x', 'f': 1, 'c': 0, 's': 1000, 'h': 'h', 'k': 3},
           'dl': [{'u': 'a', 'f': 2, 'c': 0, 's': 10, 'sc': 8, 'tc': 10},
                  {'u': 'b', 'f': 2, 'c': 0, 's': 10, 'sc': 10, 'tc': 11},
                  {'u': 'c', 'f': 2, 'c': 0, 's': 10, 'sc': 11, 'tc': 12}]}
    definition = Definition(dto)
    window = LargeSegmentSyncer.chain_window(definition, 10)
    assert [(f.sc, f.tc) for f in window] == [(10, 11), (11, 12)]
    assert LargeSegmentSyncer.chain_window(definition, 9) is None       # no hop starts at the local cn
    assert LargeSegmentSyncer.chain_window(definition, 11) is not None  # a shorter tail is fine
    dto['dl'][2]['sc'] = 9                                              # hole between hops
    assert LargeSegmentSyncer.chain_window(Definition(dto), 10) is None
    dto['dl'][2]['sc'] = 11
    dto['dl'][2]['tc'] = 13                                             # tip does not reach cn
    assert LargeSegmentSyncer.chain_window(Definition(dto), 10) is None


def test_keys_are_taken_verbatim_no_csv_parsing(env):
    backend, storage, syncer, _ = env
    odd = ['"quoted"', 'a,b', 'say "hi"', "it's"]
    backend.segments['ls'] = {'cn': 10, 'keys': odd}
    assert syncer.sync_segment('ls').status == UPDATED
    for key in odd:
        assert storage.contains('ls', key.encode()) is Membership.IN
    assert storage.contains('ls', b'quoted') is Membership.NOT_IN
