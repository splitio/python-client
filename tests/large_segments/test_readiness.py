"""``block_until_ready(wait_for_large_segments=...)`` (SDK spec lifecycle 11.1.1)."""
import asyncio
import threading
import time
from queue import Queue
from unittest import mock

import pytest

from splitio.client.factory import LargeSegmentsTimeoutException, SplitFactory, SplitFactoryAsync, TimeoutException
from splitio.exceptions import LargeSegmentsTimeoutException as ExportedException
from splitio.storage.inmemmory import InMemorySplitStorage
from tests.large_segments.fake_backend import FakeBackend
from tests.large_segments.test_manager_eval import _flag, _manager


@pytest.fixture
def backend():
    backend = FakeBackend()
    yield backend
    backend.close()


def _referencing(*names):
    storage = InMemorySplitStorage(Queue())
    storage.update([_flag(n) for n in names][:1], [], 5)   # one flag, one segment: enough for the cases below
    return storage


def test_nothing_to_wait_for_when_large_segments_are_not_configured(backend):
    manager = _manager(backend, None, InMemorySplitStorage(Queue()))
    assert not manager.active
    assert manager.is_ready() and manager.wait_ready(0)


def test_not_ready_before_the_first_flag_sync_then_when_no_segment_is_referenced(backend):
    manager = _manager(backend, {'engine': 'memory'}, InMemorySplitStorage(Queue()))
    try:
        assert not manager.is_ready()                  # referenced segments aren't known yet
        assert manager.wait_ready(0.1) is False
        manager.on_flags_synced()
        assert manager.is_ready()                      # nothing referenced: nothing to wait for
    finally:
        manager.stop()


def test_ready_once_every_referenced_segment_is_loaded(backend):
    backend.segments['vip'] = {'cn': 4, 'keys': ['u1']}
    manager = _manager(backend, {'engine': 'memory', 'refreshRate': 5}, _referencing('vip'))
    try:
        manager.start()
        assert not manager.is_ready()
        manager.on_flags_synced()
        assert manager.wait_ready(10) is True
        assert manager.is_ready()
    finally:
        manager.stop()


def test_an_empty_segment_counts_as_ready(backend):
    backend.empty.add('vip')
    manager = _manager(backend, {'engine': 'memory', 'refreshRate': 5}, _referencing('vip'))
    try:
        manager.start()
        manager.on_flags_synced()
        assert manager.wait_ready(10) is True
    finally:
        manager.stop()


def test_a_segment_that_never_loads_times_out_and_keeps_retrying(backend):
    manager = _manager(backend, {'engine': 'memory', 'refreshRate': 5}, _referencing('missing'))   # backend 404s
    try:
        manager.start()
        manager.on_flags_synced()
        started = time.monotonic()
        assert manager.wait_ready(0.3) is False
        assert 0.25 <= time.monotonic() - started < 2
        assert manager.active          # a failed sync is not a failure of the wait: it keeps going
    finally:
        manager.stop()


def test_stopping_the_manager_releases_a_waiter(backend):
    manager = _manager(backend, {'engine': 'memory'}, InMemorySplitStorage(Queue()))
    result = []
    waiter = threading.Thread(target=lambda: result.append(manager.wait_ready(10)))
    waiter.start()
    time.sleep(0.2)
    manager.stop()
    waiter.join(5)
    assert result == [True]


# ---- the factories -------------------------------------------------------------------------------------------

class _Manager(object):
    def __init__(self, ready_after=0.0):
        self.calls = []
        self._ready_at = time.monotonic() + ready_after

    def is_ready(self):
        return time.monotonic() >= self._ready_at

    def wait_ready(self, timeout):
        self.calls.append(timeout)
        deadline = None if timeout is None else time.monotonic() + timeout
        while not self.is_ready():
            if deadline is not None and time.monotonic() >= deadline:
                return False
            time.sleep(0.01)
        return True


def _sync_factory(manager, flags_ready=True):
    factory = object.__new__(SplitFactory)
    factory._storages = {'large_segments_manager': manager}
    factory._telemetry_init_producer = mock.Mock()
    factory._sdk_internal_ready_flag = threading.Event()
    factory._sdk_ready_flag = threading.Event()
    if flags_ready:
        factory._sdk_ready_flag.set()
    return factory


def test_the_exception_is_a_timeout_exception_and_is_exported():
    assert issubclass(LargeSegmentsTimeoutException, TimeoutException)
    assert ExportedException is LargeSegmentsTimeoutException


def test_sync_waits_for_large_segments_by_default_with_the_remaining_budget():
    manager = _Manager(ready_after=0.2)
    factory = _sync_factory(manager)
    factory.block_until_ready(5)
    assert manager.calls and 4 < manager.calls[0] <= 5


def test_sync_does_not_wait_when_told_not_to():
    manager = _Manager(ready_after=60)
    factory = _sync_factory(manager)
    factory.block_until_ready(1, wait_for_large_segments=False)
    assert manager.calls == []


def test_sync_timeout_after_ready_flags_is_the_distinct_exception_and_is_recorded():
    manager = _Manager(ready_after=60)
    factory = _sync_factory(manager)
    with pytest.raises(LargeSegmentsTimeoutException) as exc:
        factory.block_until_ready(0.2)
    assert 'large segments' in str(exc.value)
    factory._telemetry_init_producer.record_bur_time_out.assert_called_once()


def test_sync_flag_timeout_is_still_the_plain_exception():
    manager = _Manager()
    factory = _sync_factory(manager, flags_ready=False)
    with pytest.raises(TimeoutException) as exc:
        factory.block_until_ready(0.1)
    assert not isinstance(exc.value, LargeSegmentsTimeoutException)
    assert manager.calls == []


def test_sync_without_a_manager_is_unchanged():
    factory = _sync_factory(None)
    factory._storages = {}
    factory.block_until_ready(1)


def _async_factory(manager):
    factory = object.__new__(SplitFactoryAsync)
    factory._storages = {'large_segments_manager': manager}
    factory._telemetry_init_producer = mock.Mock(record_bur_time_out=mock.AsyncMock())
    factory._sdk_ready_flag = asyncio.Event()
    factory._sdk_ready_flag.set()
    return factory


def test_async_waits_then_times_out_with_the_distinct_exception():
    async def run():
        waiting = _Manager(ready_after=0.2)
        await _async_factory(waiting).block_until_ready(5)
        assert waiting.is_ready()

        await _async_factory(_Manager(ready_after=60)).block_until_ready(0.1, wait_for_large_segments=False)

        stuck = _async_factory(_Manager(ready_after=60))
        with pytest.raises(LargeSegmentsTimeoutException):
            await stuck.block_until_ready(0.2)
        stuck._telemetry_init_producer.record_bur_time_out.assert_awaited_once()

        await _async_factory(None).block_until_ready(1)

    asyncio.run(run())
