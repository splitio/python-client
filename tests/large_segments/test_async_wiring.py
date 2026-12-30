"""Large segments under the asyncio flavour: the threaded manager fed from the asyncio flag storages."""
import asyncio
import time

from splitio.client.util import SdkMetadata
from splitio.api.client import HttpClient
from splitio.engine.evaluator import AsyncEvaluationDataFactory, CONTROL
from splitio.large_segments.manager import CachedReferences, LargeSegmentManager
from splitio.storage.inmemmory import (InMemoryRuleBasedSegmentStorageAsync, InMemorySegmentStorageAsync,
                                       InMemorySplitStorageAsync)
from splitio.sync.split import SplitSynchronizerAsync
from tests.large_segments.fake_backend import FakeBackend, shared_tokens
from tests.large_segments.test_manager_eval import _flag


def _storages():
    queue = asyncio.Queue()
    return (InMemorySplitStorageAsync(queue), InMemorySegmentStorageAsync(queue),
            InMemoryRuleBasedSegmentStorageAsync(queue))


def test_cached_references_start_empty_and_follow_the_async_flag_storage():
    async def run():
        flags, _, rbs = _storages()
        refs = CachedReferences()
        assert refs() == frozenset()
        await refs.refresh(flags, rbs)
        assert refs() == frozenset()
        await flags.update([_flag('vip'), ], [], 5)
        await refs.refresh(flags, rbs)
        assert refs() == frozenset({'vip'})
        await flags.update([], ['f'], 6)
        await refs.refresh(flags, rbs)
        assert refs() == frozenset()
    asyncio.run(run())


def test_async_synchronizer_awaits_async_listeners_and_survives_broken_ones():
    async def run():
        flags, _, rbs = _storages()
        sync = SplitSynchronizerAsync(None, flags, rbs)

        async def attempt(*args, **kwargs):
            return True, 1, 5, 5, set()

        sync._attempt_feature_flag_sync = attempt
        calls = []

        async def async_listener():
            await asyncio.sleep(0)
            calls.append('async')

        def broken():
            raise RuntimeError('boom')

        sync.add_listener(broken)
        sync.add_listener(async_listener)
        sync.add_listener(lambda: calls.append('sync'))
        await sync.synchronize_splits()
        assert calls == ['async', 'sync']
    asyncio.run(run())


def test_async_factory_path_loads_and_evaluates_a_large_segment():
    """Manager thread + cached references + async evaluation context, end to end against the fake backend."""
    async def run():
        flags, segments, rbs = _storages()
        await flags.update([_flag('vip')], [], 5)
        backend = FakeBackend()
        backend.segments['vip'] = {'cn': 4, 'keys': ['u1', 'u2']}
        backend.segments['unused'] = {'cn': 1, 'keys': ['x']}
        refs = CachedReferences()
        http = HttpClient(1000, backend.url, backend.url, backend.url, backend.url)
        manager = LargeSegmentManager({'engine': 'memory', 'refreshRate': 5}, http, 'sdk-key', flags, rbs,
                                      factories={}, sdk_metadata=SdkMetadata('1.0', 'host', '1.2.3.4'),
                                      referenced_provider=refs, token_source=shared_tokens(http))
        try:
            assert manager.active
            manager.start()
            time.sleep(0.3)  # the sweeper has run, but nothing is referenced yet: nothing may sync
            assert manager.consumer.contains('vip', 'u1').name != 'IN'
            await refs.refresh(flags, rbs)
            manager.on_flags_synced()

            factory = AsyncEvaluationDataFactory(flags, segments, rbs, manager.consumer)
            deadline = time.time() + 10
            while time.time() < deadline:
                context = await factory.context_for('u1', ['f'])
                if context.large_segments.contains('vip', 'u1').name == 'IN':
                    break
                await asyncio.sleep(0.05)  # the loop stays free while the manager thread works
            assert context.large_segments is manager.consumer
            assert context.large_segments.contains('vip', 'u1').name == 'IN'
            assert context.large_segments.contains('vip', 'u3').name == 'NOT_IN'
            assert 'unused' not in manager.consumer.segment_names()
        finally:
            manager.stop()
            backend.close()
    asyncio.run(run())


def test_without_a_manager_the_async_context_has_no_large_segments():
    async def run():
        flags, segments, rbs = _storages()
        context = await AsyncEvaluationDataFactory(flags, segments, rbs).context_for('u1', [])
        assert context.large_segments is None
    asyncio.run(run())
