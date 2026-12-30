"""StorageHousekeeping: eviction and corruption repair."""
from splitio.large_segments.housekeeping import StorageHousekeeping
from splitio.large_segments.memory import MemoryLargeSegmentStorage


class FakeSyncer(object):
    def __init__(self):
        self.requests, self.forgotten = [], []

    def request(self, name, full=False, respect_backoff=True):
        self.requests.append((name, full))

    def forget(self, name):
        self.forgotten.append(name)


def _load(storage, name, cn=1):
    storage.set_empty(name, cn)


def test_evicts_unreferenced_segments_and_forgets_their_sync_state():
    storage, syncer = MemoryLargeSegmentStorage(100), FakeSyncer()
    for name in ('keep', 'drop1', 'drop2'):
        _load(storage, name)
    evicted = StorageHousekeeping(storage, syncer).evict_unreferenced({'keep'})
    assert sorted(evicted) == ['drop1', 'drop2']
    assert storage.segment_names() == {'keep'}
    assert sorted(syncer.forgotten) == ['drop1', 'drop2']


def test_nothing_to_evict_leaves_syncer_alone():
    storage, syncer = MemoryLargeSegmentStorage(100), FakeSyncer()
    _load(storage, 'keep')
    assert StorageHousekeeping(storage, syncer).evict_unreferenced({'keep'}) == []
    assert syncer.forgotten == []


def test_corruption_requests_a_full_resync():
    syncer = FakeSyncer()
    StorageHousekeeping(MemoryLargeSegmentStorage(100), syncer).on_corruption('ls')
    assert syncer.requests == [('ls', True)]
