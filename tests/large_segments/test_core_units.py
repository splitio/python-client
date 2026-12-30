import pytest

from splitio.large_segments.config import LargeSegmentsConfig
from splitio.large_segments.discovery import resolve
from splitio.large_segments.keyrules import InvalidKey, check_key, strictly_increasing
from splitio.large_segments.memory import MemoryLargeSegmentStorage
from splitio.large_segments.types import ApplyKind, Hop, LargeSegmentsError, Membership, Snapshot


def test_config_defaults_and_unknown_options():
    cfg = LargeSegmentsConfig({'engine': 'memory', 'bogus': 1, 'memory': {'maxKeys': 7}})
    assert cfg.enabled and cfg.memory_max_keys == 7 and cfg.refresh_rate == 60 and cfg.max_concurrent_fetches == 5
    assert cfg.verification == 'full' and cfg.full_check_interval == 3600 and cfg.min_free_disk_bytes == 0


def test_off_unless_the_block_is_supplied(caplog):
    assert not LargeSegmentsConfig(None).enabled
    assert LargeSegmentsConfig({}).enabled and LargeSegmentsConfig({'engine': 'memory'}).enabled
    caplog.set_level('WARNING', logger='splitio.large_segments.config')
    assert LargeSegmentsConfig({'engine': 'memory', 'enabled': False}).enabled   # there is no enabled option
    assert 'unknown option' in caplog.text and 'enabled' in caplog.text


def test_resolve_rules():
    class EP(object):
        def __init__(self, name):
            self.name = name
    assert resolve(LargeSegmentsConfig({'engine': 'memory'}), {}).memory
    assert resolve(LargeSegmentsConfig(None), {}).missing                 # memory is never auto-selected
    assert resolve(LargeSegmentsConfig({'engine': 'nope'}), {'a': EP('a')}).missing
    with pytest.raises(LargeSegmentsError):
        resolve(LargeSegmentsConfig(None), {'a': EP('a'), 'b': EP('b')})


def test_key_rules():
    check_key(b'ok')
    for bad in (b'', b'a\rb', b'x' * 251):
        with pytest.raises(InvalidKey):
            check_key(bad)
    with pytest.raises(InvalidKey):
        list(strictly_increasing([b'b', b'a']))
    with pytest.raises(InvalidKey):
        list(strictly_increasing([b'a', b'a']))


def test_memory_storage_cap_and_delta_over_cap():
    storage = MemoryLargeSegmentStorage(3)
    assert storage.apply_snapshot('s', Snapshot(1, 3, 1, iter([b'a', b'b', b'c']))).committed
    assert storage.contains('s', 'b') is Membership.IN
    over = storage.apply_delta_chain('s', [Hop(1, 2, iter([b'+d']))], 2)
    assert not over.committed                                    # delta past the cap is discarded
    assert storage.change_number('s') == 1 and storage.contains('s', 'a') is Membership.IN
    assert storage.apply_snapshot('t', Snapshot(1, 4, 1, iter([b'a', b'b', b'c', b'd']))).kind in (
        ApplyKind.CAPACITY_EXCEEDED, ApplyKind.INVALID)
    assert storage.accepted_formats() == [1]


def _snap(cn, keys):
    return Snapshot(cn, len(keys), 1, iter(keys))


def test_memory_snapshot_validation():
    storage = MemoryLargeSegmentStorage(10)
    assert storage.apply_snapshot('s', Snapshot(1, 1, 3, iter([]))).kind is ApplyKind.INVALID      # not plain text
    assert storage.apply_snapshot('s', _snap(1, [b'b', b'a'])).kind is ApplyKind.INVALID           # unsorted
    assert 'count_mismatch' in storage.apply_snapshot('s', Snapshot(1, 5, 1, iter([b'a']))).reason
    assert storage.contains('s', 'a') is Membership.NOT_READY                                      # nothing half-applied


def test_memory_delta_chain_merges_and_collapses_hops():
    storage = MemoryLargeSegmentStorage(10)
    assert storage.apply_delta_chain('s', [], 2).kind is ApplyKind.ERROR                           # no base yet
    assert storage.apply_snapshot('s', _snap(1, [b'a', b'c', b'e'])).committed
    out = storage.apply_delta_chain('s', [Hop(1, 2, iter([b'+b', b'-c'])), Hop(2, 3, iter([b'+a', b'-b', b'+d']))], 3)
    assert out.committed and out.cn == 3
    assert [storage.contains('s', k) for k in ('a', 'b', 'c', 'd', 'e')] == [
        Membership.IN, Membership.NOT_IN, Membership.NOT_IN, Membership.IN, Membership.IN]
    assert storage.apply_delta_chain('s', [Hop(3, 4, iter([b'~x']))], 4).kind is ApplyKind.INVALID  # bad op


def test_memory_empty_remove_evict_and_close():
    storage = MemoryLargeSegmentStorage(10)
    assert storage.set_empty('e', 4).committed
    assert storage.contains('e', 'x') is Membership.NOT_IN and storage.segment_names() == {'e'}
    storage.apply_snapshot('a', _snap(1, [b'a']))
    storage.apply_snapshot('b', _snap(1, [b'b']))
    assert storage.total_keys() == 2
    assert sorted(storage.evict_unreferenced({'a'})) == ['b', 'e']
    storage.remove('a')
    assert storage.segment_names() == set()
    storage.apply_snapshot('a', _snap(1, [b'a']))
    storage.close()
    assert storage.contains('a', 'a') is Membership.NOT_READY


def test_memory_preflight_and_capacity_marks_the_segment():
    storage = MemoryLargeSegmentStorage(2)
    assert storage.preflight_snapshot('s', 2, 100) is None
    refused = storage.preflight_snapshot('s', 3, 100)
    assert refused.kind is ApplyKind.CAPACITY_EXCEEDED
    assert storage.contains('s', 'a') is Membership.CAPACITY_EXCEEDED


def test_flat_buffer_round_trip():
    from splitio.large_segments.memory import FlatKeyBuffer
    buf = FlatKeyBuffer.build([b'a', b'b', b'd'])
    assert buf.count == 3 and buf.key_at(1) == b'b' and buf.lower_bound(b'c') == 2
    assert buf.contains('d') and buf.contains(b'a') and not buf.contains('c')
    assert FlatKeyBuffer.empty().count == 0
