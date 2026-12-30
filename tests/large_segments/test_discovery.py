"""Engine resolution (SDK spec sec. 5): memory, an engine object, a name, or the single installed engine."""
import pytest

from splitio.large_segments import discovery
from splitio.large_segments.config import LargeSegmentsConfig
from splitio.large_segments.discovery import Resolution, resolve
from splitio.large_segments.engine import LargeSegmentDiskEngine
from splitio.large_segments.types import LargeSegmentsError


class Engine(LargeSegmentDiskEngine):
    def name(self): return 'fake'
    def version(self): return 1
    def accepted_formats(self): return [1]
    def build_from_snapshot(self, directory, lines): raise NotImplementedError
    def apply_delta(self, old_directory, new_directory, hops): raise NotImplementedError
    def open(self, directory): raise NotImplementedError
    def verify(self, directory, level): raise NotImplementedError


class EntryPoint(object):
    def __init__(self, name, target):
        self.name = name
        self._target = target

    def load(self):
        if isinstance(self._target, Exception):
            raise self._target
        return self._target


def cfg(engine=None, configured=True):
    return LargeSegmentsConfig({'engine': engine} if configured and engine is not None else ({} if configured else None))


def test_memory_and_engine_objects_need_no_lookup():
    assert resolve(cfg('memory'), {}).memory
    engine = Engine()
    resolution = resolve(LargeSegmentsConfig({'engine': engine}), {})
    assert resolution.engine is engine and not resolution.memory and not resolution.missing


def test_other_types_are_a_configuration_error():
    with pytest.raises(LargeSegmentsError, match='engine must be'):
        resolve(LargeSegmentsConfig({'engine': 42}), {})


def test_a_named_engine_is_loaded_and_a_missing_one_is_reported(caplog):
    assert isinstance(resolve(cfg('fake'), {'fake': EntryPoint('fake', Engine)}).engine, Engine)
    caplog.set_level('ERROR')
    assert resolve(cfg('nope'), {'fake': EntryPoint('fake', Engine)}).missing
    assert 'not installed' in caplog.text and 'fake' in caplog.text
    assert resolve(cfg('nope'), {}).missing and 'none' in caplog.text


def test_unspecified_engine_picks_the_only_installed_one():
    assert isinstance(resolve(cfg(), {'fake': EntryPoint('fake', Engine)}).engine, Engine)


@pytest.mark.parametrize('configured,level', [(True, 'ERROR'), (False, 'INFO')])
def test_nothing_installed_is_missing_and_logged_by_how_it_was_configured(caplog, configured, level):
    caplog.set_level('INFO')
    assert resolve(cfg(configured=configured), {}).missing
    assert [r.levelname for r in caplog.records if 'no large segments engine' in r.getMessage()] == [level]


def test_a_broken_entry_point_is_a_configuration_error():
    with pytest.raises(LargeSegmentsError, match='could not load'):
        resolve(cfg('x'), {'x': EntryPoint('x', RuntimeError('import failed'))})
    with pytest.raises(LargeSegmentsError, match='did not return'):
        resolve(cfg('x'), {'x': EntryPoint('x', lambda: object())})


def test_resolution_flags():
    assert Resolution().missing and not Resolution(memory=True).missing


def test_installed_engine_factories_reads_the_entry_point_group(monkeypatch):
    class Eps(object):
        def select(self, group):
            assert group == discovery.ENTRY_POINT_GROUP
            return [EntryPoint('fake', Engine)]
    from importlib import metadata
    monkeypatch.setattr(metadata, 'entry_points', lambda: Eps())
    assert list(discovery.installed_engine_factories()) == ['fake']
