"""DiskLargeSegmentStorage: writer paths, startup classification, runtime corruption, readers, roles, fork."""
import os
import time

import pytest

from splitio.large_segments import discovery  # noqa: F401  (import check only)
from splitio.large_segments.engine import EngineError, Reason, VerifyLevel
from splitio.large_segments.local import disk as disk_module
from splitio.large_segments.local import fs
from splitio.large_segments.local.disk import DiskLargeSegmentStorage
from splitio.large_segments.types import (ApplyKind, AttachOutcome, Hop, Membership, OpenOutcome, Role,
                                          SegmentClass, Snapshot)
from tests.large_segments.fake_disk_engine import FakeDiskEngine, corrupt

ENV = 'env-1'
OLD = '2000-01-01T00:00:00Z'


@pytest.fixture(autouse=True)
def _no_background_polling(monkeypatch):
    monkeypatch.setattr(disk_module, 'POLL_INTERVAL', 3600)


@pytest.fixture
def opened(tmp_path):
    made = []

    def build(root=None, engine=None, **kwargs):
        storage = DiskLargeSegmentStorage(str(root or tmp_path / 'root'), engine or FakeDiskEngine(), **kwargs)
        made.append(storage)
        return storage

    yield build
    for storage in made:
        storage.close()


@pytest.fixture
def make(opened):
    """A writer attached to the root, ready to apply."""
    def build(**kwargs):
        storage = opened(**kwargs)
        assert storage.open() is OpenOutcome.WRITER
        assert storage.attach(ENV) is AttachOutcome.READY
        return storage
    return build


def snap(cn, keys, fmt=1, k=None):
    keys = [key.encode() if isinstance(key, str) else key for key in keys]
    return Snapshot(cn, len(keys) if k is None else k, fmt, iter(keys))


def hop(sc, tc, *ops):
    return Hop(sc, tc, iter(ops))


def state(storage):
    return fs.read_json(os.path.join(storage._root, 'state.json'))


def gen_dir(storage, name, cn, build=1):
    return storage._gen_dir(name, cn, build)


# ---- open ------------------------------------------------------------------------------------------------------

def test_open_new_root_is_writer_and_creates_lock(opened, tmp_path):
    storage = opened()
    assert storage.open() is OpenOutcome.WRITER
    assert storage.role() is Role.WRITER and not storage.disabled
    assert (tmp_path / 'root' / 'LOCK').exists()


def test_open_second_process_view_is_reader(opened):
    first, second = opened(), opened()
    assert first.open() is OpenOutcome.WRITER
    assert second.open() is OpenOutcome.READER
    assert second.role() is Role.READER


def test_open_rejects_unsupported_filesystem(opened, monkeypatch):
    monkeypatch.setattr(fs, 'filesystem_type', lambda path: (False, 'nfs'))
    storage = opened()
    assert storage.open() is OpenOutcome.UNSUPPORTED_FILESYSTEM
    assert storage.disabled
    assert storage.contains('seg', 'k') is Membership.NOT_READY
    assert storage.attach(ENV) is AttachOutcome.WAITING


def test_open_rejects_foreign_directory(opened, tmp_path):
    root = tmp_path / 'root'
    root.mkdir()
    (root / 'notes.txt').write_text('hello')
    storage = opened()
    assert storage.open() is OpenOutcome.FOREIGN_DIRECTORY
    assert storage.disabled


def test_open_reports_io_errors(opened, tmp_path):
    (tmp_path / 'root').write_text('a file, not a directory')
    storage = opened()
    assert storage.open() is OpenOutcome.ERROR
    assert storage.disabled


def test_attach_before_open_waits(opened):
    assert opened().attach(ENV) is AttachOutcome.WAITING


# ---- attach (writer) -------------------------------------------------------------------------------------------

def test_attach_writes_layout(make):
    storage = make()
    layout = fs.read_json(os.path.join(storage._root, 'layout.json'))
    assert layout['envId'] == ENV and layout['layoutVersion'] == disk_module.LAYOUT_VERSION
    assert os.path.isdir(os.path.join(storage._root, 'tmp'))


def _prepared_root(tmp_path, layout):
    root = tmp_path / 'root'
    (root / 'segments' / 'old-seg-0123456789ab' / '1-1').mkdir(parents=True)
    fs.atomic_write_json(str(root / 'layout.json'), layout)
    fs.atomic_write_json(str(root / 'state.json'), {'seq': 3, 'segments': {
        'old-seg': {'cn': 1, 'keys': 1, 'store': {'engine': 'fake', 'engineVersion': 1, 'build': 1}}}})
    return root


@pytest.mark.parametrize('layout, outcome', [
    ({'layoutVersion': 99, 'envId': ENV}, AttachOutcome.LAYOUT_MISMATCH),
    ({'layoutVersion': disk_module.LAYOUT_VERSION, 'envId': 'someone-else'}, AttachOutcome.FOREIGN_ENVIRONMENT),
])
def test_attach_wipes_segments_of_other_layout_or_environment(opened, tmp_path, layout, outcome):
    root = _prepared_root(tmp_path, layout)
    storage = opened(root=root)
    assert storage.open() is OpenOutcome.WRITER
    assert storage.attach(ENV) is outcome
    assert os.listdir(str(root / 'segments')) == []
    assert state(storage)['segments'] == {}
    assert fs.read_json(str(root / 'layout.json'))['envId'] == ENV


def test_attach_unreadable_layout_counts_as_mismatch(opened, tmp_path):
    root = tmp_path / 'root'
    root.mkdir()
    (root / 'layout.json').write_text('{not json')
    storage = opened(root=root)
    assert storage.open() is OpenOutcome.WRITER
    assert storage.attach(ENV) is AttachOutcome.LAYOUT_MISMATCH


def test_attach_refuses_files_without_layout(opened, tmp_path):
    root = tmp_path / 'root'
    root.mkdir()
    (root / 'LOCK').write_text('')
    (root / 'junk').write_text('x')
    storage = opened(root=root)
    assert storage.open() is OpenOutcome.WRITER
    assert storage.attach(ENV) is AttachOutcome.WAITING
    assert storage.disabled


# ---- snapshots -------------------------------------------------------------------------------------------------

def test_apply_snapshot_serves_keys_and_persists_state(make):
    storage = make()
    outcome = storage.apply_snapshot('seg', snap(10, ['a', 'b', 'c']))
    assert outcome.committed and (outcome.cn, outcome.keys) == (10, 3)
    assert storage.contains('seg', 'b') is Membership.IN
    assert storage.contains('seg', 'zz') is Membership.NOT_IN
    assert storage.contains('other', 'a') is Membership.NOT_READY
    assert storage.change_number('seg') == 10 and storage.segment_names() == {'seg'}
    entry = state(storage)['segments']['seg']
    assert (entry['cn'], entry['keys'], entry['store']['build']) == (10, 3, 1)
    assert os.path.isdir(gen_dir(storage, 'seg', 10))
    assert os.listdir(os.path.join(storage._root, 'tmp')) == []


def test_apply_snapshot_new_cn_replaces_generation(make):
    storage = make()
    storage.apply_snapshot('seg', snap(10, ['a']))
    storage.apply_snapshot('seg', snap(11, ['b']))
    assert storage.contains('seg', 'a') is Membership.NOT_IN and storage.contains('seg', 'b') is Membership.IN
    assert not os.path.exists(gen_dir(storage, 'seg', 10))


def test_apply_snapshot_same_cn_bumps_build(make):
    storage = make()
    storage.apply_snapshot('seg', snap(10, ['a']))
    storage.apply_snapshot('seg', snap(10, ['a', 'b']))
    assert state(storage)['segments']['seg']['store']['build'] == 2
    assert os.path.isdir(gen_dir(storage, 'seg', 10, 2)) and not os.path.exists(gen_dir(storage, 'seg', 10, 1))


def test_apply_snapshot_rejections(make):
    storage = make()
    assert storage.apply_snapshot('seg', snap(1, ['a'], fmt=3)).reason == 'format_unsupported'
    assert storage.apply_snapshot('seg', snap(1, ['b', 'a'])).kind is ApplyKind.INVALID
    mismatch = storage.apply_snapshot('seg', snap(1, ['a', 'b'], k=5))
    assert mismatch.kind is ApplyKind.INVALID and mismatch.reason.startswith('count_mismatch')
    assert storage.segment_names() == set()
    assert os.listdir(os.path.join(storage._root, 'tmp')) == []


@pytest.mark.parametrize('reason, kind', [
    (Reason.DISK_FULL, ApplyKind.DISK_FULL),
    (Reason.SNAPSHOT_INVALID, ApplyKind.INVALID),
    (Reason.IO, ApplyKind.ERROR),
])
def test_apply_snapshot_maps_engine_failures(make, reason, kind):
    engine = FakeDiskEngine()
    storage = make(engine=engine)
    engine.fail_build = EngineError(reason, 'boom')
    assert storage.apply_snapshot('seg', snap(1, ['a'])).kind is kind


def test_apply_snapshot_install_failure_leaves_nothing_behind(make):
    engine = FakeDiskEngine()
    storage = make(engine=engine)
    engine.fail_open = EngineError(Reason.IO, 'cannot open')
    outcome = storage.apply_snapshot('seg', snap(1, ['a']))
    assert outcome.kind is ApplyKind.ERROR and outcome.reason.startswith('install_failed')
    assert not os.path.exists(gen_dir(storage, 'seg', 1))
    assert storage.segment_names() == set()


def test_apply_snapshot_commit_failure_closes_handle(make, monkeypatch):
    engine = FakeDiskEngine()
    storage = make(engine=engine)

    def broken(path, document):
        raise OSError('disk went away')
    monkeypatch.setattr(fs, 'atomic_write_json', broken)
    outcome = storage.apply_snapshot('seg', snap(1, ['a']))
    assert outcome.kind is ApplyKind.ERROR and outcome.reason.startswith('commit_failed')
    assert engine.opened[-1].closed
    assert not os.path.exists(gen_dir(storage, 'seg', 1))


def test_preflight_snapshot_checks_free_space(make, monkeypatch):
    storage = make(min_free_disk_bytes=10)
    assert storage.preflight_snapshot('seg', keys=10, download_bytes=100) is None
    monkeypatch.setattr(fs, 'free_bytes', lambda path: 0)
    assert storage.preflight_snapshot('seg', keys=10, download_bytes=100).kind is ApplyKind.DISK_FULL


def test_only_the_writer_applies(opened):
    writer, reader = opened(), opened()
    writer.open()
    assert reader.open() is OpenOutcome.READER
    assert reader.apply_snapshot('seg', snap(1, ['a'])).reason == 'not_writer'     # not attached yet
    assert writer.apply_snapshot('seg', snap(1, ['a'])).reason == 'not_writer'     # writer, but not attached
    writer.attach(ENV)
    reader.attach(ENV)
    for outcome in (reader.apply_snapshot('seg', snap(1, ['a'])), reader.apply_delta_chain('seg', [], 2),
                    reader.set_empty('seg', 3), reader.preflight_snapshot('seg', 1, 1)):
        assert outcome.reason == 'not_writer'


# ---- delta chains ----------------------------------------------------------------------------------------------

def test_apply_delta_chain_updates_in_one_generation(make):
    storage = make()
    storage.apply_snapshot('seg', snap(10, ['a', 'b', 'c']))
    outcome = storage.apply_delta_chain('seg', [hop(10, 11, b'-a', b'+d'), hop(11, 12, b'+e')], 12)
    assert outcome.committed and (outcome.cn, outcome.keys) == (12, 4)
    assert [storage.contains('seg', k) for k in 'abcde'] == [
        Membership.NOT_IN, Membership.IN, Membership.IN, Membership.IN, Membership.IN]
    assert storage.change_number('seg') == 12
    assert state(storage)['segments']['seg']['keys'] == 4
    assert not os.path.exists(gen_dir(storage, 'seg', 10)) and os.path.isdir(gen_dir(storage, 'seg', 12))
    assert os.listdir(os.path.join(storage._root, 'tmp')) == []


def test_apply_delta_chain_requires_a_base(make):
    storage = make()
    assert storage.apply_delta_chain('seg', [hop(1, 2, b'+a')], 2).reason == 'no_base_generation'
    storage.set_empty('seg', 5)
    assert storage.apply_delta_chain('seg', [hop(5, 6, b'+a')], 6).reason == 'no_base_generation'


def test_apply_delta_chain_rejects_malformed_delta(make):
    storage = make()
    storage.apply_snapshot('seg', snap(10, ['a']))
    outcome = storage.apply_delta_chain('seg', [hop(10, 11, b'nope')], 11)
    assert outcome.kind is ApplyKind.INVALID and outcome.reason.startswith('delta_invalid')
    assert storage.change_number('seg') == 10 and storage.contains('seg', 'a') is Membership.IN


@pytest.mark.parametrize('reason, kind', [
    (Reason.DISK_FULL, ApplyKind.DISK_FULL),
    (Reason.DELTA_INVALID, ApplyKind.INVALID),
    (Reason.COUNT_MISMATCH, ApplyKind.INVALID),
    (Reason.IO, ApplyKind.ERROR),
])
def test_apply_delta_chain_maps_engine_failures(make, reason, kind):
    engine = FakeDiskEngine()
    storage = make(engine=engine)
    storage.apply_snapshot('seg', snap(10, ['a']))
    engine.fail_apply = EngineError(reason, 'boom')
    assert storage.apply_delta_chain('seg', [hop(10, 11, b'+b')], 11).kind is kind
    assert storage.change_number('seg') == 10


def test_apply_delta_chain_needs_free_space_for_the_copy(make, monkeypatch):
    storage = make(min_free_disk_bytes=10)
    storage.apply_snapshot('seg', snap(10, ['a']))
    monkeypatch.setattr(fs, 'free_bytes', lambda path: 0)
    assert storage.apply_delta_chain('seg', [hop(10, 11, b'+b')], 11).kind is ApplyKind.DISK_FULL


def test_apply_delta_chain_install_failure_is_an_error(make):
    engine = FakeDiskEngine()
    storage = make(engine=engine)
    storage.apply_snapshot('seg', snap(10, ['a']))
    engine.fail_open = EngineError(Reason.IO, 'cannot open')
    outcome = storage.apply_delta_chain('seg', [hop(10, 11, b'+b')], 11)
    assert outcome.kind is ApplyKind.ERROR and outcome.reason.startswith('install_failed')
    assert storage.change_number('seg') == 10


def test_delta_on_a_stale_corrupt_base_is_refused_and_the_segment_dropped(make):
    storage = make()
    storage.apply_snapshot('seg', snap(10, ['a']))
    storage._commit(lambda s: s['seg'].__setitem__('verifiedAt', OLD))
    corrupt(gen_dir(storage, 'seg', 10))
    outcome = storage.apply_delta_chain('seg', [hop(10, 11, b'+b')], 11)
    assert outcome.kind is ApplyKind.INVALID and outcome.reason == 'base_corrupt'
    assert 'seg' not in state(storage)['segments'] and storage.contains('seg', 'a') is Membership.NOT_READY


def test_delta_on_a_stale_healthy_base_runs_the_full_check_first(make):
    storage = make()
    storage.apply_snapshot('seg', snap(10, ['a']))
    storage._commit(lambda s: s['seg'].__setitem__('verifiedAt', OLD))
    assert storage.apply_delta_chain('seg', [hop(10, 11, b'+b')], 11).committed
    # a delta never refreshes verifiedAt, so the check just done stays the reference
    assert state(storage)['segments']['seg']['verifiedAt'] != OLD


# ---- empty / remove / evict / info -------------------------------------------------------------------------------

def test_set_empty_replaces_a_store(make):
    storage = make()
    storage.apply_snapshot('seg', snap(10, ['a']))
    outcome = storage.set_empty('seg', 11)
    assert outcome.committed and (outcome.cn, outcome.keys) == (11, 0)
    assert storage.contains('seg', 'a') is Membership.NOT_IN
    assert storage.change_number('seg') == 11
    assert not os.path.exists(gen_dir(storage, 'seg', 10))
    assert storage.info('seg').startup_class is SegmentClass.EMPTY


def test_remove(make):
    storage = make()
    storage.apply_snapshot('seg', snap(10, ['a']))
    storage.remove('seg')
    assert storage.contains('seg', 'a') is Membership.NOT_READY and 'seg' not in state(storage)['segments']
    storage.remove('never-seen')                       # unknown: no error


def test_remove_is_a_no_op_for_readers(opened):
    writer, reader = opened(), opened()
    writer.open()
    reader.open()
    reader.remove('seg')                                # not attached, not a writer: nothing happens


def test_evict_unreferenced_honours_the_grace_period(make):
    storage = make()
    storage.apply_snapshot('keep', snap(1, ['a']))
    storage.apply_snapshot('drop', snap(1, ['a']))
    assert storage.evict_unreferenced({'keep'}, grace=3600) == []
    assert storage.evict_unreferenced({'keep', 'drop'}, grace=3600) == []     # referenced again: timer resets
    assert storage.evict_unreferenced({'keep'}, grace=0) == ['drop']
    assert storage.segment_names() == {'keep'} and 'drop' not in state(storage)['segments']


def test_evict_unreferenced_is_writer_only(opened):
    reader = opened()
    assert reader.evict_unreferenced(set()) == []


def test_info_and_verify(make):
    storage = make()
    assert storage.info('seg') is None
    storage.apply_snapshot('seg', snap(10, ['a', 'b']))
    info = storage.info('seg')
    assert (info.engine, info.engine_version, info.cn, info.build, info.keys) == ('fake', 1, 10, 1, 2)
    assert info.startup_class is SegmentClass.VALID
    assert storage.verify('seg', VerifyLevel.FULL).keys == 2
    assert storage.verify('unknown', VerifyLevel.QUICK).reason is Reason.MISSING
    storage.set_empty('empty', 1)
    assert storage.verify('empty', VerifyLevel.QUICK).reason is Reason.MISSING
    assert storage.accepted_formats() == [1]


# ---- freshness (full check) ------------------------------------------------------------------------------------------

def test_ensure_fresh_skips_recent_unknown_and_non_full(make):
    storage = make()
    storage.apply_snapshot('seg', snap(10, ['a']))
    assert storage.ensure_fresh('seg') and storage.ensure_fresh('unknown')
    storage._verification = 'quick'
    storage._commit(lambda s: s['seg'].__setitem__('verifiedAt', OLD))
    assert storage.ensure_fresh('seg') and state(storage)['segments']['seg']['verifiedAt'] == OLD


def test_ensure_fresh_refreshes_verified_at(make):
    storage = make()
    storage.apply_snapshot('seg', snap(10, ['a']))
    storage._commit(lambda s: s['seg'].__setitem__('verifiedAt', OLD))
    assert storage.ensure_fresh('seg')
    assert state(storage)['segments']['seg']['verifiedAt'] != OLD


def test_ensure_fresh_drops_a_count_mismatch(make):
    storage = make()
    storage.apply_snapshot('seg', snap(10, ['a']))
    storage._commit(lambda s: s['seg'].update({'verifiedAt': OLD, 'keys': 99}))
    assert not storage.ensure_fresh('seg')
    assert storage.counters['ls_corrupt_dropped'] == 1 and 'seg' not in state(storage)['segments']


def test_full_check_pass_reports_and_notifies(make):
    notified = []
    storage = make(corruption_listener=notified.append)
    storage.apply_snapshot('good', snap(1, ['a']))
    storage.apply_snapshot('bad', snap(1, ['a']))
    storage._commit(lambda s: [e.__setitem__('verifiedAt', OLD) for e in s.values()])
    corrupt(gen_dir(storage, 'bad', 1))
    assert storage.full_check_pass() == ['bad']
    assert notified == ['bad'] and storage.segment_names() == {'good'}


def test_full_check_pass_stops_when_asked(make):
    storage = make()
    storage.apply_snapshot('seg', snap(1, ['a']))
    storage._stop.set()
    assert storage.full_check_pass() == []


# ---- startup classification ------------------------------------------------------------------------------------------

def _restart(opened, first, **kwargs):
    first.close()
    second = opened(root=first._root, **kwargs)
    assert second.open() is OpenOutcome.WRITER
    second.attach(ENV)
    return second


def test_restart_serves_valid_and_empty_segments(make, opened):
    first = make()
    first.apply_snapshot('seg', snap(10, ['a', 'b']))
    first.set_empty('empty', 4)
    second = _restart(opened, first)
    assert second.contains('seg', 'a') is Membership.IN and second.contains('seg', 'c') is Membership.NOT_IN
    assert second.contains('empty', 'a') is Membership.NOT_IN
    assert second.change_number('seg') == 10 and second.change_number('empty') == 4


def test_restart_removes_unreferenced_files(make, opened):
    first = make()
    first.apply_snapshot('seg', snap(10, ['a']))
    stray_generation = os.path.join(first._seg_dir('seg'), '9-1')
    stray_segment = os.path.join(first._root, 'segments', 'orphan-000000000000')
    os.makedirs(stray_generation)
    os.makedirs(stray_segment)
    left_over_tmp = os.path.join(first._root, 'tmp', 'half-built')
    os.makedirs(left_over_tmp)
    second = _restart(opened, first)
    assert not os.path.exists(stray_generation) and not os.path.exists(stray_segment)
    assert not os.path.exists(left_over_tmp)
    assert second.contains('seg', 'a') is Membership.IN


@pytest.mark.parametrize('damage', ['engine_version', 'store_missing', 'entry_unreadable', 'engine_check',
                                    'open_fails', 'no_store_with_keys'])
def test_restart_drops_corrupt_segments(make, opened, damage):
    engine = FakeDiskEngine()
    first = make(engine=engine)
    first.apply_snapshot('seg', snap(10, ['a']))
    root = first._root
    second_engine = FakeDiskEngine(version=2 if damage == 'engine_version' else 1)
    generation = gen_dir(first, 'seg', 10)
    first.close()
    if damage == 'store_missing':
        import shutil
        shutil.rmtree(generation)
    elif damage == 'entry_unreadable':
        doc = fs.read_json(os.path.join(root, 'state.json'))
        del doc['segments']['seg']['cn']
        fs.atomic_write_json(os.path.join(root, 'state.json'), doc)
    elif damage == 'no_store_with_keys':
        doc = fs.read_json(os.path.join(root, 'state.json'))
        del doc['segments']['seg']['store']
        fs.atomic_write_json(os.path.join(root, 'state.json'), doc)
    elif damage == 'engine_check':
        corrupt(generation)
    elif damage == 'open_fails':
        second_engine.fail_open = EngineError(Reason.IO, 'cannot open')
    second = opened(root=root, engine=second_engine)
    assert second.open() is OpenOutcome.WRITER
    second.attach(ENV)
    assert second.contains('seg', 'a') is Membership.NOT_READY
    assert 'seg' not in fs.read_json(os.path.join(root, 'state.json'))['segments']


def test_restart_with_unreadable_state_wipes_segments(make, opened):
    first = make()
    first.apply_snapshot('seg', snap(10, ['a']))
    root = first._root
    first.close()
    with open(os.path.join(root, 'state.json'), 'w') as stream:
        stream.write('{broken')
    second = opened(root=root)
    second.open()
    second.attach(ENV)
    assert second.contains('seg', 'a') is Membership.NOT_READY
    assert os.listdir(os.path.join(root, 'segments')) == []


# ---- runtime corruption ----------------------------------------------------------------------------------------------

def test_runtime_read_error_drops_the_segment_and_asks_for_a_resync(make):
    engine = FakeDiskEngine()
    notified = []
    storage = make(engine=engine, corruption_listener=notified.append)
    engine.read_error = EngineError(Reason.IO, 'page checksum')
    storage.apply_snapshot('seg', snap(10, ['a']))
    assert storage.contains('seg', 'a') is Membership.ERROR
    assert storage.counters['ls_corrupt_dropped'] == 1 and notified == ['seg']
    assert 'seg' not in state(storage)['segments']
    assert storage.contains('seg', 'a') is Membership.NOT_READY


def test_corruption_listener_can_be_set_later(make):
    engine = FakeDiskEngine()
    storage = make(engine=engine)
    notified = []
    storage.set_corruption_listener(notified.append)
    engine.read_error = EngineError(Reason.IO, 'boom')
    storage.apply_snapshot('seg', snap(10, ['a']))
    storage.contains('seg', 'a')
    assert notified == ['seg']


def test_runtime_read_error_survives_an_undeletable_store(make, monkeypatch):
    engine = FakeDiskEngine()
    storage = make(engine=engine)
    engine.read_error = EngineError(Reason.IO, 'boom')
    storage.apply_snapshot('seg', snap(10, ['a']))

    def failing(mutate):
        raise OSError('state.json not writable')
    monkeypatch.setattr(storage, '_commit', failing)
    assert storage.contains('seg', 'a') is Membership.ERROR      # logged, not raised


def test_undeletable_generation_is_counted_not_raised(make, monkeypatch):
    storage = make()
    storage.apply_snapshot('seg', snap(10, ['a']))

    def failing(path):
        raise OSError('busy')
    monkeypatch.setattr(disk_module.shutil, 'rmtree', failing)
    storage._delete('/anywhere')
    assert storage.counters['ls_undeleted_generations'] == 1


# ---- readers ---------------------------------------------------------------------------------------------------------

@pytest.fixture
def pair(opened):
    writer, reader = opened(), opened()
    assert writer.open() is OpenOutcome.WRITER and reader.open() is OpenOutcome.READER
    writer.attach(ENV)
    assert reader.attach(ENV) is AttachOutcome.READY
    return writer, reader


def test_reader_follows_the_writer(pair):
    writer, reader = pair
    assert reader.contains('seg', 'a') is Membership.NOT_READY
    writer.apply_snapshot('seg', snap(10, ['a']))
    reader._follow_state()
    assert reader.contains('seg', 'a') is Membership.IN and reader.change_number('seg') == 10
    writer.apply_delta_chain('seg', [hop(10, 11, b'+b')], 11)
    reader._follow_state()
    assert reader.contains('seg', 'b') is Membership.IN and reader.change_number('seg') == 11
    reader._follow_state()                                    # same seq: nothing to do
    writer.remove('seg')
    reader._follow_state()
    assert reader.contains('seg', 'a') is Membership.NOT_READY


def test_reader_serves_an_empty_segment(pair):
    writer, reader = pair
    writer.set_empty('seg', 3)
    reader._follow_state()
    assert reader.contains('seg', 'a') is Membership.NOT_IN and reader.change_number('seg') == 3


def test_reader_marks_a_corrupt_generation_unready_until_a_new_one(pair):
    writer, reader = pair
    writer.apply_snapshot('seg', snap(10, ['a']))
    corrupt(gen_dir(writer, 'seg', 10))
    reader._follow_state()
    assert reader.contains('seg', 'a') is Membership.NOT_READY
    reader._follow_state(force=True)                          # still the same generation: stays unready
    assert reader.contains('seg', 'a') is Membership.NOT_READY
    writer.apply_snapshot('seg', snap(11, ['a']))
    reader._follow_state()
    assert reader.contains('seg', 'a') is Membership.IN


def test_reader_runtime_read_error_waits_for_a_new_generation(opened):
    engine = FakeDiskEngine()
    writer, reader = opened(), opened(engine=engine)
    writer.open()
    reader.open()
    writer.attach(ENV)
    reader.attach(ENV)
    writer.apply_snapshot('seg', snap(10, ['a']))
    engine.read_error = EngineError(Reason.IO, 'boom')
    reader._follow_state()
    assert reader.contains('seg', 'a') is Membership.ERROR
    assert reader.contains('seg', 'a') is Membership.NOT_READY
    assert 'seg' in state(writer)['segments']                 # a reader never edits the root


def test_reader_waits_for_a_layout(opened, tmp_path):
    writer, reader = opened(), opened()
    writer.open()
    reader.open()
    assert reader.attach(ENV) is AttachOutcome.WAITING        # the writer hasn't attached yet
    writer.attach(ENV)
    reader._follow_state()                                    # attaches lazily
    assert reader._attached


def test_reader_of_another_environment_disables_itself(opened):
    writer, reader = opened(), opened()
    writer.open()
    reader.open()
    writer.attach(ENV)
    assert reader.attach('other-env') is AttachOutcome.FOREIGN_ENVIRONMENT
    assert reader.disabled and reader.contains('seg', 'a') is Membership.NOT_READY


def test_reader_tolerates_layout_and_state_being_rewritten(pair):
    writer, reader = pair
    with open(os.path.join(reader._root, 'state.json'), 'w') as stream:
        stream.write('{partial')
    reader._follow_state()                                    # unreadable state: wait
    with open(os.path.join(reader._root, 'layout.json'), 'w') as stream:
        stream.write('{partial')
    assert not reader._validate_layout_as_reader()
    os.remove(os.path.join(reader._root, 'layout.json'))
    assert not reader._validate_layout_as_reader()


def test_reader_with_a_wrong_layout_version_does_not_follow(pair):
    writer, reader = pair
    writer.apply_snapshot('seg', snap(10, ['a']))
    fs.atomic_write_json(os.path.join(reader._root, 'layout.json'), {'layoutVersion': 99, 'envId': ENV})
    reader._follow_state()
    assert reader.contains('seg', 'a') is Membership.NOT_READY


# ---- roles -----------------------------------------------------------------------------------------------------------

def test_reader_takes_over_when_the_writer_goes_away(pair):
    writer, reader = pair
    writer.apply_snapshot('seg', snap(10, ['a']))
    roles = []
    reader.on_role_change(roles.append)
    reader._reader_tick()                                     # lock still held: only follows
    assert reader.role() is Role.READER and reader.contains('seg', 'a') is Membership.IN
    writer.close()
    reader._next_lock_try = 0
    reader._reader_tick()
    assert reader.role() is Role.WRITER and roles == [Role.WRITER]
    assert reader.contains('seg', 'a') is Membership.IN
    assert reader.apply_snapshot('seg', snap(11, ['b'])).committed


def test_failed_takeover_releases_the_lock(pair, monkeypatch):
    writer, reader = pair
    writer.close()

    def failing():
        raise OSError('no space')
    monkeypatch.setattr(reader, '_attach_writer', failing)
    reader._next_lock_try = 0
    reader._reader_tick()
    assert reader.role() is Role.READER and not reader._lock.held


def test_writer_steps_down_when_its_lock_file_is_replaced(make):
    writer = make()
    writer.apply_snapshot('seg', snap(10, ['a']))
    roles = []

    def bad_callback(role):
        roles.append(role)
        raise RuntimeError('callback failure must not propagate')
    writer.on_role_change(bad_callback)
    os.remove(os.path.join(writer._root, 'LOCK'))
    writer._writer_tick()
    assert writer.role() is Role.READER and roles == [Role.READER]
    assert writer.counters['ls_lock_replaced'] == 1
    assert writer.contains('seg', 'a') is Membership.NOT_READY


def test_writer_tick_is_quiet_while_the_lock_is_held(make):
    writer = make()
    writer._writer_tick()
    assert writer.role() is Role.WRITER and writer.counters['ls_lock_replaced'] == 0


# ---- background loop -------------------------------------------------------------------------------------------------

def test_loop_runs_the_first_full_check_and_survives_errors(opened, monkeypatch):
    monkeypatch.setattr(disk_module, 'POLL_INTERVAL', 0.05)
    storage = opened()
    storage.open()
    storage.attach(ENV)
    storage.apply_snapshot('seg', snap(10, ['a']))
    storage._commit(lambda s: s['seg'].__setitem__('verifiedAt', OLD))
    deadline = time.time() + 5
    while time.time() < deadline and state(storage)['segments']['seg']['verifiedAt'] == OLD:
        time.sleep(0.05)
    assert state(storage)['segments']['seg']['verifiedAt'] != OLD

    ticks = []

    def failing():
        ticks.append(1)
        raise RuntimeError('tick failure')
    monkeypatch.setattr(storage, '_writer_tick', failing)
    deadline = time.time() + 5
    while time.time() < deadline and len(ticks) < 2:
        time.sleep(0.05)
    assert len(ticks) >= 2                                    # the loop kept going after the first failure


def test_attach_twice_keeps_one_thread(make):
    storage = make()
    thread = storage._thread
    storage._start_thread()
    assert storage._thread is thread


# ---- fork ------------------------------------------------------------------------------------------------------------

def test_fork_hook_ignores_processes_that_did_not_fork(make):
    storage = make()
    disk_module._after_fork_in_child()
    assert storage.role() is Role.WRITER


def test_a_forked_child_abandons_the_lock_and_re_elects(make):
    storage = make()
    storage.apply_snapshot('seg', snap(10, ['a']))
    leaked_fd = storage._lock._fd
    # Pretend we are the child: the pids recorded by the storage and its lock are the parent's.
    storage._pid = -1
    storage._lock._pid = -1
    assert storage.contains('seg', 'a') is Membership.NOT_READY       # state was reset; re-election is under way
    deadline = time.time() + 5
    while time.time() < deadline and storage._role is None:
        time.sleep(0.05)
    assert storage._role is Role.READER                                # the parent (this fd) still holds LOCK
    os.close(leaked_fd)


def test_a_forked_child_of_a_disabled_storage_stays_disabled(opened, monkeypatch):
    monkeypatch.setattr(fs, 'filesystem_type', lambda path: (False, 'nfs'))
    storage = opened()
    storage.open()
    storage._pid = -1
    assert storage.contains('seg', 'a') is Membership.NOT_READY
    assert storage.disabled


def test_reinit_logs_instead_of_raising(opened, monkeypatch):
    storage = opened()

    def failing():
        raise RuntimeError('boom')
    monkeypatch.setattr(storage, 'open', failing)
    storage._reinit()                                          # must not raise


# ---- verifying a generation that is already open (LMDB refuses a second open in the same process) ---------------------

def test_full_check_passes_through_the_open_handle(make):
    storage = make()
    storage.apply_snapshot('seg', snap(10, ['a', 'b']))
    assert storage.contains('seg', 'a') is Membership.IN          # the generation is open in this process
    assert storage.verify('seg', VerifyLevel.QUICK).valid
    assert storage.verify('seg', VerifyLevel.FULL).keys == 2


def test_ensure_fresh_and_full_check_pass_keep_a_segment_that_is_open(make):
    storage = make()
    storage.apply_snapshot('seg', snap(10, ['a']))
    storage._commit(lambda s: s['seg'].__setitem__('verifiedAt', OLD))
    assert storage.ensure_fresh('seg')
    storage._commit(lambda s: s['seg'].__setitem__('verifiedAt', OLD))
    assert storage.full_check_pass() == []
    assert storage.counters['ls_corrupt_dropped'] == 0
    assert storage.contains('seg', 'a') is Membership.IN


def test_a_full_check_through_the_handle_still_detects_corruption(make):
    storage = make()
    storage.apply_snapshot('seg', snap(10, ['a']))
    corrupt(gen_dir(storage, 'seg', 10))
    assert not storage.verify('seg', VerifyLevel.FULL).valid
    storage._commit(lambda s: s['seg'].__setitem__('verifiedAt', OLD))
    assert not storage.ensure_fresh('seg')
    assert storage.counters['ls_corrupt_dropped'] == 1


def test_a_promoted_reader_keeps_the_generation_it_already_serves(pair):
    writer, reader = pair
    writer.apply_snapshot('seg', snap(10, ['a']))
    reader._reader_tick()
    assert reader.contains('seg', 'a') is Membership.IN           # open in the reader
    writer.close()
    reader._next_lock_try = 0
    reader._reader_tick()
    assert reader.role() is Role.WRITER
    assert reader.counters['ls_corrupt_dropped'] == 0
    assert state(reader)['segments']['seg']['cn'] == 10
    assert reader.contains('seg', 'a') is Membership.IN


def test_a_promoted_reader_still_drops_a_corrupt_generation(pair):
    writer, reader = pair
    writer.apply_snapshot('seg', snap(10, ['a']))
    reader._reader_tick()
    assert reader.contains('seg', 'a') is Membership.IN
    corrupt(gen_dir(reader, 'seg', 10))
    writer.close()
    reader._next_lock_try = 0
    reader._reader_tick()
    assert reader.role() is Role.WRITER and 'seg' not in state(reader)['segments']


def test_registry_verify_is_none_without_a_valid_open_generation(make):
    storage = make()
    registry = storage._registry
    assert registry.verify('nothing', VerifyLevel.QUICK) is None
    storage.apply_snapshot('seg', snap(10, ['a']))
    assert registry.verify('seg', VerifyLevel.QUICK).valid
    storage.set_empty('seg', 11)
    assert registry.verify('seg', VerifyLevel.QUICK) is None


# ---- a storage built before a fork and opened afterwards (preforked factory) -------------------------------------------

def test_a_storage_opened_after_a_fork_it_was_built_before_keeps_its_lock(opened, monkeypatch):
    storage = opened()
    real_pid = os.getpid()
    monkeypatch.setattr(os, 'getpid', lambda: real_pid + 1000)    # "this is the worker": built under another pid
    assert storage.open() is OpenOutcome.WRITER
    assert storage.attach(ENV) is AttachOutcome.READY
    storage.apply_snapshot('seg', snap(10, ['a']))
    assert storage.contains('seg', 'a') is Membership.IN          # the read path must not see a fork and reopen
    assert storage.role() is Role.WRITER and storage._lock.held
