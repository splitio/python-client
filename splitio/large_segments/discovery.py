"""Engine resolution (SDK spec sec. 5, ``largeSegments.engine``).

Engines are separate pip packages that register an entry point in the group
``splitio.large_segments.engines`` whose target is a zero-argument callable returning a
``LargeSegmentDiskEngine``. Users may also pass an engine object directly.
"""
import logging

from splitio.large_segments.config import ENGINE_MEMORY
from splitio.large_segments.engine import LargeSegmentDiskEngine
from splitio.large_segments.types import LargeSegmentsError

ENTRY_POINT_GROUP = 'splitio.large_segments.engines'

_LOGGER = logging.getLogger(__name__)


def installed_engine_factories():
    """Return ``{name: entry_point}`` for every installed engine package."""
    try:
        from importlib import metadata
    except ImportError:  # pragma: no cover - Python < 3.8
        import importlib_metadata as metadata
    eps = metadata.entry_points()
    if hasattr(eps, 'select'):
        group = eps.select(group=ENTRY_POINT_GROUP)
    else:  # pragma: no cover - Python 3.8 / 3.9 dict API
        group = eps.get(ENTRY_POINT_GROUP, [])
    return {ep.name: ep for ep in group}


class Resolution(object):
    """Outcome of engine resolution: a disk engine, memory, or nothing (``ls_engine_missing``)."""

    __slots__ = ('memory', 'engine')

    def __init__(self, memory=False, engine=None):
        self.memory = memory
        self.engine = engine

    @property
    def missing(self):
        return not self.memory and self.engine is None


def resolve(cfg, factories=None):
    """Pick the engine for ``cfg`` (a LargeSegmentsConfig).

    * ``engine == "memory"``: the in-memory storage.
    * ``engine`` is an engine object: use it.
    * ``engine`` is a name: load that installed engine; not installed -> missing.
    * unspecified: exactly one installed disk engine -> use it; none -> missing; several -> configuration error.
      The in-memory storage is never selected automatically.
    """
    if cfg.engine == ENGINE_MEMORY:
        return Resolution(memory=True)
    if isinstance(cfg.engine, LargeSegmentDiskEngine):
        return Resolution(engine=cfg.engine)
    if cfg.engine is not None and not isinstance(cfg.engine, str):
        raise LargeSegmentsError('largeSegments.engine must be "memory", an engine name or an engine object, got %r'
                                 % (cfg.engine,))

    factories = installed_engine_factories() if factories is None else factories
    if cfg.engine is not None:
        ep = factories.get(cfg.engine)
        if ep is None:
            _LOGGER.error('largeSegments.engine=%r is not installed (installed: %s); large segments will return '
                          'control / ls_engine_missing. Install it with pip install splitio_client[large_segments_%s]',
                          cfg.engine, ', '.join(sorted(factories)) or 'none', cfg.engine)
            return Resolution()
        return Resolution(engine=_load(ep))
    if not factories:
        log = _LOGGER.error if cfg.configured else _LOGGER.info
        log('no large segments engine is configured or installed; large segment matchers will return '
            'control / ls_engine_missing')
        return Resolution()
    if len(factories) > 1:
        raise LargeSegmentsError('several large segment engines are installed (%s): set largeSegments.engine'
                                 % ', '.join(sorted(factories)))
    return Resolution(engine=_load(next(iter(factories.values()))))


def _load(entry_point):
    try:
        engine = entry_point.load()()
    except Exception as exc:  # pylint: disable=broad-except
        raise LargeSegmentsError('could not load large segment engine %r: %s' % (entry_point.name, exc)) from exc
    if not isinstance(engine, LargeSegmentDiskEngine):
        raise LargeSegmentsError('entry point %r did not return a LargeSegmentDiskEngine' % entry_point.name)
    return engine
