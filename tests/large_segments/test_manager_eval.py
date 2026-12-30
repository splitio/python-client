"""Manager wiring + matcher / evaluator labels."""
import time
from queue import Queue

import pytest

from splitio.client.util import SdkMetadata

from splitio.api.client import HttpClient
from splitio.engine.evaluator import CONTROL, EvaluationContext, Evaluator
from splitio.large_segments.manager import LargeSegmentManager
from splitio.large_segments.types import LargeSegmentsError
from splitio.models import splits
from splitio.storage.inmemmory import InMemoryRuleBasedSegmentStorage, InMemorySplitStorage
from tests.large_segments.fake_backend import FakeBackend, shared_tokens


def _flag(ls_name='vip'):
    return splits.from_raw({
        'name': 'f', 'trafficTypeName': 'user', 'seed': 1, 'status': 'ACTIVE', 'killed': False,
        'defaultTreatment': 'off', 'changeNumber': 5, 'algo': 2, 'trafficAllocation': 100,
        'trafficAllocationSeed': 1,
        'conditions': [{'conditionType': 'ROLLOUT', 'label': 'in ls', 'matcherGroup': {'combiner': 'AND', 'matchers': [
            {'matcherType': 'IN_LARGE_SEGMENT', 'negate': False, 'keySelector': {'trafficType': 'user', 'attribute': None},
             'userDefinedLargeSegmentMatcherData': {'largeSegmentName': ls_name}}]},
            'partitions': [{'treatment': 'on', 'size': 100}]}]})


class _Fallback(object):
    def resolve(self, name, label):
        from collections import namedtuple
        return namedtuple('R', 'treatment label config')(CONTROL, label, None)


def _evaluate(consumer, key='u1'):
    flag = _flag()
    ctx = EvaluationContext({'f': flag}, {}, {}, consumer)
    from splitio.engine.splitters import Splitter
    return Evaluator(Splitter(), _Fallback()).eval_with_context(key, None, 'f', {}, ctx)


def _manager(backend, cfg, flag_storage):
    http = HttpClient(1000, backend.url, backend.url, backend.url, backend.url)
    return LargeSegmentManager(cfg, http, 'sdk-key', flag_storage, InMemoryRuleBasedSegmentStorage(Queue()), factories={},
                               sdk_metadata=SdkMetadata('1.0', 'host', '1.2.3.4'), token_source=shared_tokens(http))


def test_labels_without_engine_and_when_not_ready():
    flag_storage = InMemorySplitStorage(Queue())
    backend = FakeBackend()
    try:
        missing = _manager(backend, None, flag_storage)
        assert not missing.active
        out = _evaluate(missing.consumer)
        assert (out['treatment'], out['impression']['label']) == (CONTROL, 'ls_engine_missing')
        assert _evaluate(None)['impression']['label'] == 'ls_engine_missing'

        ready = _manager(backend, {'engine': 'memory'}, flag_storage)
        out = _evaluate(ready.consumer)
        assert (out['treatment'], out['impression']['label']) == (CONTROL, 'ls_not_ready')
        ready.stop()
    finally:
        backend.close()


def test_memory_manager_syncs_referenced_segments_and_evaluates():
    flag_storage = InMemorySplitStorage(Queue())
    flag_storage.update([_flag()], [], 5)
    backend = FakeBackend()
    backend.segments['vip'] = {'cn': 4, 'keys': ['u1', 'u2']}
    backend.segments['unused'] = {'cn': 1, 'keys': ['x']}
    try:
        manager = _manager(backend, {'engine': 'memory', 'refreshRate': 5}, flag_storage)
        assert manager.active
        manager.start()
        manager.on_flags_synced()
        deadline = time.time() + 10
        while time.time() < deadline and _evaluate(manager.consumer)['treatment'] == CONTROL:
            time.sleep(0.05)
        assert _evaluate(manager.consumer, 'u1')['treatment'] == 'on'
        assert _evaluate(manager.consumer, 'nobody')['treatment'] == 'off'
        assert not any('unused' in r for r in backend.requests)
        manager.stop()
    finally:
        backend.close()


def test_disk_engine_without_storage_path_is_engine_missing():
    from splitio.large_segments.engine import LargeSegmentDiskEngine

    class Fake(LargeSegmentDiskEngine):
        name, version = 'fake', '1'

        def accepted_formats(self): return [1]
        def build_from_snapshot(self, directory, lines): raise NotImplementedError
        def apply_delta(self, old, new, hops): raise NotImplementedError
        def open(self, directory): raise NotImplementedError
        def verify(self, directory, level, expected_keys=None): raise NotImplementedError

    backend = FakeBackend()
    try:
        manager = _manager(backend, {'engine': Fake()}, InMemorySplitStorage(Queue()))
        assert not manager.active
        assert _evaluate(manager.consumer)['impression']['label'] == 'ls_engine_missing'
    finally:
        backend.close()


def test_several_installed_engines_is_a_configuration_error():
    backend = FakeBackend()
    http = HttpClient(1000, backend.url, backend.url, backend.url, backend.url)
    try:
        with pytest.raises(LargeSegmentsError):
            LargeSegmentManager({}, http, 'k', InMemorySplitStorage(Queue()), factories={'a': object(), 'b': object()})
    finally:
        backend.close()


def test_large_segments_are_off_by_default_even_with_several_engines_installed():
    backend = FakeBackend()
    http = HttpClient(1000, backend.url, backend.url, backend.url, backend.url)
    engines = {'a': object(), 'b': object()}
    try:
        manager = LargeSegmentManager(None, http, 'k', InMemorySplitStorage(Queue()), factories=engines)
        assert not manager.active
        assert not [p for p in backend.requests if 'largeSegment' in p or 'v3/auth' in p]   # nothing was contacted
    finally:
        backend.close()


def test_sqlite_engine_end_to_end_with_restart(tmp_path):
    sqlite_engine = pytest.importorskip('splitio_ls_sqlite').engine()
    flag_storage = InMemorySplitStorage(Queue())
    flag_storage.update([_flag()], [], 5)
    backend = FakeBackend()
    backend.segments['vip'] = {'cn': 4, 'keys': ['u1', 'u2']}
    cfg = {'engine': sqlite_engine, 'storagePath': str(tmp_path / 'ls'), 'refreshRate': 5}
    try:
        manager = _manager(backend, cfg, flag_storage)
        assert manager.active
        manager.start()
        manager.on_flags_synced()
        deadline = time.time() + 10
        while time.time() < deadline and _evaluate(manager.consumer)['treatment'] == CONTROL:
            time.sleep(0.05)
        assert _evaluate(manager.consumer, 'u2')['treatment'] == 'on'
        manager.stop()

        # restart: the committed generation is served again without any backend call
        backend.requests.clear()
        again = _manager(backend, cfg, flag_storage)
        again.start()
        deadline = time.time() + 10
        while time.time() < deadline and _evaluate(again.consumer)['treatment'] == CONTROL:
            time.sleep(0.05)
        assert _evaluate(again.consumer, 'u1')['treatment'] == 'on'
        again.stop()
    finally:
        backend.close()


def test_active_manager_requires_the_shared_token_source():
    backend = FakeBackend()
    http = HttpClient(1000, backend.url, backend.url, backend.url, backend.url)
    try:
        with pytest.raises(ValueError):
            LargeSegmentManager({'engine': 'memory'}, http, 'k', InMemorySplitStorage(Queue()), factories={})
    finally:
        backend.close()


# ---- preforked factories: the root is opened (and LOCK taken) at start(), not at construction ------------------------

def _deferred(backend, cfg, **kwargs):
    http = HttpClient(1000, backend.url, backend.url, backend.url, backend.url)
    return LargeSegmentManager(cfg, http, 'sdk-key', InMemorySplitStorage(Queue()), InMemoryRuleBasedSegmentStorage(Queue()),
                               factories={}, sdk_metadata=SdkMetadata('1.0', 'host', '1.2.3.4'),
                               token_source=shared_tokens(http), deferred_open=True, **kwargs)


def test_a_preforked_manager_does_not_touch_the_root_until_start(tmp_path):
    from splitio.large_segments.types import Role
    from tests.large_segments.fake_disk_engine import FakeDiskEngine
    root = tmp_path / 'ls'
    backend = FakeBackend()
    cfg = {'engine': FakeDiskEngine(), 'storagePath': str(root), 'refreshRate': 5}
    other = None
    try:
        master = _deferred(backend, cfg)
        assert master.active and not root.exists()                   # nothing opened, no LOCK held by the master
        other = _deferred(backend, dict(cfg, engine=FakeDiskEngine()))
        other.start()                                                # a worker: wins the lock
        assert (root / 'LOCK').exists() and other._storage.role() is Role.WRITER
        master.start()                                               # a second worker: becomes a reader
        assert master._storage.role() is Role.READER
    finally:
        for manager in (master, other):
            if manager is not None:
                manager.stop()
        backend.close()


def test_a_preforked_manager_with_an_unusable_root_deactivates_at_start(tmp_path):
    from tests.large_segments.fake_disk_engine import FakeDiskEngine
    root = tmp_path / 'ls'
    root.mkdir()
    (root / 'notes.txt').write_text('not a large segments root')
    backend = FakeBackend()
    try:
        manager = _deferred(backend, {'engine': FakeDiskEngine(), 'storagePath': str(root)})
        assert manager.active                                        # not known until the root is opened
        manager.start()
        assert not manager.active
        assert _evaluate(manager.consumer)['impression']['label'] == 'ls_engine_missing'
    finally:
        backend.close()


def test_a_non_preforked_manager_with_an_unusable_root_is_inactive_at_construction(tmp_path):
    from tests.large_segments.fake_disk_engine import FakeDiskEngine
    root = tmp_path / 'ls'
    root.mkdir()
    (root / 'notes.txt').write_text('not a large segments root')
    backend = FakeBackend()
    try:
        manager = _manager(backend, {'engine': FakeDiskEngine(), 'storagePath': str(root)}, InMemorySplitStorage(Queue()))
        assert not manager.active and manager._storage is None
    finally:
        backend.close()
