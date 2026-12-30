"""LargeSegmentRegistry: states, atomic swap, reference-counted retirement, lookups through open handles."""
import threading

import pytest

from splitio.large_segments.engine import EngineError, Reason, VerifyLevel, verify_ok
from splitio.large_segments.registry import LargeSegmentRegistry, State
from splitio.large_segments.types import Membership


class FakeGeneration(object):
    def __init__(self, keys=(), fail_with=None, close_fails=False):
        self.keys = set(keys)
        self.closed = 0
        self._fail_with = fail_with
        self._close_fails = close_fails

    def contains(self, key):
        if self._fail_with is not None:
            raise self._fail_with
        return key in self.keys

    def verify(self, level):
        return verify_ok(len(self.keys))

    def close(self):
        self.closed += 1
        if self._close_fails:
            raise RuntimeError('boom')


def test_lookup_answers_by_state():
    reg = LargeSegmentRegistry()
    assert reg.lookup('s', 'a') is Membership.NOT_READY                  # unknown segment
    reg.publish('s', FakeGeneration(['a']), 5, 1)
    assert reg.lookup('s', 'a') is Membership.IN and reg.lookup('s', 'b') is Membership.NOT_IN
    reg.publish_empty('e', 3)
    assert reg.lookup('e', 'a') is Membership.NOT_IN
    reg.mark('c', State.CAPACITY_EXCEEDED)
    assert reg.lookup('c', 'a') is Membership.CAPACITY_EXCEEDED
    reg.mark('bad', State.CORRUPT)
    assert reg.lookup('bad', 'a') is Membership.NOT_READY


def test_an_engine_error_is_reported_and_never_a_silent_not_in():
    seen = []
    reg = LargeSegmentRegistry(on_error=lambda name, entry, exc: seen.append((name, exc.reason)))
    reg.publish('s', FakeGeneration(fail_with=EngineError(Reason.OTHER, 'io')), 1, 1)
    assert reg.lookup('s', 'a') is Membership.ERROR
    assert seen == [('s', Reason.OTHER)]
    quiet = LargeSegmentRegistry()
    quiet.publish('s', FakeGeneration(fail_with=EngineError(Reason.OTHER)), 1, 1)
    assert quiet.lookup('s', 'a') is Membership.ERROR                     # no callback is fine


def test_swap_closes_the_old_generation_only_after_the_last_evaluation_drains():
    reg = LargeSegmentRegistry()
    old, new = FakeGeneration(['a']), FakeGeneration(['b'])
    reg.publish('s', old, 1, 1)
    ref = reg.entry('s').ref
    assert ref.acquire()                         # an evaluation is running on the old generation
    reg.publish('s', new, 2, 1)
    assert old.closed == 0 and reg.change_number('s') == 2
    assert reg.lookup('s', 'b') is Membership.IN and reg.lookup('s', 'a') is Membership.NOT_IN
    assert not ref.acquire()                     # retired: nobody new may take it
    ref.release()
    assert old.closed == 1
    assert new.closed == 0


def test_a_retired_generation_between_read_and_acquire_is_retried_then_not_ready():
    reg = LargeSegmentRegistry()
    reg.publish('s', FakeGeneration(['a']), 1, 1)
    entry = reg.entry('s')
    entry.ref.retire()                            # retired but still the published entry
    assert reg.lookup('s', 'a') is Membership.NOT_READY
    assert reg.verify('s', VerifyLevel.QUICK) is None


def test_a_failing_close_is_logged_not_raised(caplog):
    reg = LargeSegmentRegistry()
    reg.publish('s', FakeGeneration(close_fails=True), 1, 1)
    caplog.set_level('WARNING')
    reg.remove('s')
    assert 'error closing a retired generation' in caplog.text


def test_verify_goes_through_the_open_generation():
    reg = LargeSegmentRegistry()
    assert reg.verify('s', VerifyLevel.FULL) is None                      # nothing open
    reg.publish_empty('e', 1)
    assert reg.verify('e', VerifyLevel.FULL) is None                      # empty has no store
    reg.publish('s', FakeGeneration(['a', 'b']), 1, 2)
    result = reg.verify('s', VerifyLevel.FULL)
    assert result.valid and result.keys == 2


def test_names_change_numbers_and_totals():
    reg = LargeSegmentRegistry()
    reg.publish('a', FakeGeneration(), 7, 10)
    reg.publish('b', FakeGeneration(), 8, 5)
    reg.publish_empty('e', 2)
    reg.mark('c', State.CAPACITY_EXCEEDED)
    assert reg.names() == {'a', 'b', 'e'} and reg.all_names() == {'a', 'b', 'e', 'c'}
    assert reg.change_number('a') == 7 and reg.change_number('e') == 2 and reg.change_number('c') is None
    assert reg.change_number('missing') is None
    assert reg.total_keys() == 15 and reg.total_keys(exclude='a') == 5


def test_close_all_retires_everything():
    reg = LargeSegmentRegistry()
    gens = [FakeGeneration(), FakeGeneration()]
    reg.publish('a', gens[0], 1, 1)
    reg.publish('b', gens[1], 1, 1)
    reg.close_all()
    assert [g.closed for g in gens] == [1, 1] and reg.all_names() == set()


def test_concurrent_lookups_and_swaps_never_see_a_closed_generation():
    reg = LargeSegmentRegistry()

    class Strict(FakeGeneration):
        def contains(self, key):
            assert not self.closed, 'lookup on a closed generation'
            return True

    reg.publish('s', Strict(), 0, 1)
    stop = threading.Event()
    failures = []

    def reader():
        while not stop.is_set():
            try:
                assert reg.lookup('s', 'k') in (Membership.IN, Membership.NOT_READY)
            except AssertionError as exc:
                failures.append(exc)
                return

    threads = [threading.Thread(target=reader) for _ in range(4)]
    for t in threads:
        t.start()
    for i in range(300):
        reg.publish('s', Strict(), i + 1, 1)
    stop.set()
    for t in threads:
        t.join()
    assert failures == []
