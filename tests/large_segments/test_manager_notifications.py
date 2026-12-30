"""Manager: queueing of ``ls[]`` push entries (SDK spec sec. 7.6) and the flag synchronizer's listener hook."""
from queue import Queue
from types import SimpleNamespace

import pytest

from splitio.storage.inmemmory import InMemorySplitStorage
from splitio.sync.synchronizer import Synchronizer
from tests.large_segments.fake_backend import FakeBackend
from tests.large_segments.test_manager_eval import _flag, _manager
from tests.large_segments.test_syncer_definition import FILLER, _entry


# ---- manager -----------------------------------------------------------------------------------------------------

class _Recorder(object):
    def __init__(self):
        self.calls = []

    def request(self, name, full=False, respect_backoff=True, definition=None):
        self.calls.append((name, definition))
        return True

    def stop(self, wait=True):
        pass


@pytest.fixture
def manager():
    backend = FakeBackend()
    flags = InMemorySplitStorage(Queue())
    flags.update([_flag('vip')], [], 5)
    mgr = _manager(backend, {'engine': 'memory'}, flags)
    mgr._syncer = _Recorder()
    yield mgr, backend
    mgr.stop()
    backend.close()


def _raw(backend, name, cn):
    return _entry(backend, name, cn, ['k1'] + FILLER)


def test_entries_for_referenced_segments_are_queued_and_others_ignored(manager):
    mgr, backend = manager
    mgr.on_flags_synced()
    mgr.on_notification([_raw(backend, 'vip', 7), _raw(backend, 'other', 7)])
    assert [(n, d.cn) for n, d in mgr._syncer.calls] == [('vip', 7)]


def test_entries_are_held_until_the_first_flag_sync(manager):
    mgr, backend = manager
    mgr.on_notification([_raw(backend, 'vip', 7)])
    mgr.on_notification([_raw(backend, 'vip', 9), _raw(backend, 'vip', 8)])    # keeps the newest per segment
    assert mgr._syncer.calls == []
    mgr.on_flags_synced()
    mgr._release_held()
    assert [(n, d.cn) for n, d in mgr._syncer.calls] == [('vip', 9)]
    mgr._release_held()                                                         # nothing is queued twice
    assert len(mgr._syncer.calls) == 1


@pytest.mark.parametrize('entries', [None, [], 'nope', [{'n': 'vip'}], [{'n': 'vip', 't': 'WHAT', 'v': '2.0', 'cn': 3}],
                                     [{'n': 'vip', 't': 'LS_EMPTY', 'v': '9.0', 'cn': 3}]])
def test_unparseable_notifications_trigger_a_sweep(manager, entries):
    mgr, _ = manager
    mgr.on_flags_synced()
    mgr._wake.clear()
    mgr.on_notification(entries)
    assert mgr._wake.is_set()
    assert mgr._syncer.calls == []


def test_inactive_manager_and_readers_ignore_notifications(manager):
    mgr, backend = manager
    mgr.on_flags_synced()
    from splitio.large_segments.types import Role
    mgr._storage_role = lambda: Role.READER
    mgr.on_notification([_raw(backend, 'vip', 7)])
    assert mgr._syncer.calls == []
    mgr._storage_role = lambda: Role.WRITER
    mgr.active = False
    mgr.on_notification([_raw(backend, 'vip', 7)])
    assert mgr._syncer.calls == []


def test_synchronizer_forwards_entries_to_the_listener_or_drops_them(mocker):
    sync = Synchronizer(mocker.Mock(), mocker.Mock())
    update = SimpleNamespace(entries=[{'n': 'ls'}])
    sync.handle_large_segment_update(update)                   # no listener: ignored, no error
    seen = []
    sync.set_large_segments_listener(seen.append)
    sync.handle_large_segment_update(update)
    assert seen == [[{'n': 'ls'}]]


def test_the_sweep_loop_attaches_releases_held_entries_and_requests_every_referenced_segment(manager):
    mgr, backend = manager
    mgr.on_notification([_raw(backend, 'vip', 7)])             # held: flags not synced yet
    mgr.on_flags_synced()
    mgr._attach = lambda: True
    mgr._stop.set()                                            # one iteration of the loop is enough
    mgr._stop.clear()
    iterations = []
    original_wait = mgr._wake.wait

    def stop_after_one(timeout=None):
        iterations.append(timeout)
        mgr._stop.set()
        return original_wait(0)
    mgr._wake.wait = stop_after_one
    mgr._run()
    names = [n for n, _ in mgr._syncer.calls]
    assert names.count('vip') == 2                              # the held push entry, then the sweep
    assert iterations


def test_a_failing_sweep_is_logged_and_the_loop_keeps_going(manager):
    mgr, _ = manager

    def boom():
        raise RuntimeError('sweep bug')
    mgr._attach = boom
    mgr._wake.wait = lambda timeout=None: mgr._stop.set()
    mgr._run()                                                  # must not raise


def test_attach_reports_unusable_storage_and_auth_errors(manager):
    from splitio.auth.core import AuthError
    from splitio.large_segments.types import AttachOutcome
    mgr, _ = manager
    mgr._attached = False

    class _Storage(object):
        outcome = AttachOutcome.WAITING

        def attach(self, env_id):
            if isinstance(self.outcome, Exception):
                raise self.outcome
            return self.outcome
    storage = _Storage()
    mgr._storage = storage
    mgr._tokens = SimpleNamespace(current=lambda: SimpleNamespace(response=SimpleNamespace(env_id='e')))
    assert mgr._attach() is False and not mgr._attached          # waiting for the writer: try again later
    storage.outcome = AuthError('no token')
    assert mgr._attach() is False and mgr.active
    storage.outcome = AttachOutcome.READY
    assert mgr._attach() is True and mgr._attached
    assert mgr._attach() is True                                  # already attached
    mgr._attached = False
    storage.outcome = next(o for o in AttachOutcome if o not in (AttachOutcome.READY, AttachOutcome.WAITING))
    assert mgr._attach() is False
    assert not mgr.active and mgr._stop.is_set()
