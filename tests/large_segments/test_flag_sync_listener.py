"""The flag synchronizer's listener hook (what triggers large segment syncs)."""
from queue import Queue

from splitio.storage.inmemmory import InMemoryRuleBasedSegmentStorage, InMemorySplitStorage
from splitio.sync.split import SplitSynchronizer


def _synchronizer(attempts):
    sync = SplitSynchronizer(None, InMemorySplitStorage(Queue()), InMemoryRuleBasedSegmentStorage(Queue()))
    results = iter(attempts)
    sync._attempt_feature_flag_sync = lambda *args, **kwargs: next(results)
    return sync


def _attempt(success):
    return success, 1, 5, 5, set()


def test_listener_runs_after_successful_sync_only():
    calls = []
    sync = _synchronizer([_attempt(True), _attempt(False), _attempt(False)])
    sync.add_listener(lambda: calls.append(1))
    sync.synchronize_splits()
    assert calls == [1]
    sync.synchronize_splits()  # both the normal and the CDN-bypass attempts fail
    assert calls == [1]


def test_listener_runs_after_cdn_bypass_success():
    calls = []
    sync = _synchronizer([_attempt(False), _attempt(True)])
    sync.add_listener(lambda: calls.append(1))
    sync.synchronize_splits()
    assert calls == [1]


def test_failing_listener_does_not_break_sync_or_other_listeners():
    calls = []
    sync = _synchronizer([_attempt(True)])

    def broken():
        raise RuntimeError('boom')

    sync.add_listener(broken)
    sync.add_listener(lambda: calls.append(1))
    assert sync.synchronize_splits() == set()
    assert calls == [1]
