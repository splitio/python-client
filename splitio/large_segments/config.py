"""``largeSegments`` configuration (SDK spec sec. 5). Nested dict under the factory's ``largeSegments`` key.

Only operational knobs are exposed. Protocol semantics (formats, chain rules, artifact choice, ...) are
not configurable, by design.
"""
import logging

_LOGGER = logging.getLogger(__name__)

ENGINE_MEMORY = 'memory'

_DEFAULTS = {
    'engine': None,                 # "memory" | an installed engine name | an engine object
    'memory': {'maxKeys': 5000000},
    'storagePath': None,            # mandatory for disk engines, no default
    'fullCheckInterval': 3600,      # seconds
    'verification': 'full',         # "full" | "quick"
    'preferSqliteArtifact': True,   # accepted for spec parity; `sa` adoption is not implemented yet
    'maxConcurrentSyncs': 2,        # concurrent builds / applies / verifies
    'maxConcurrentFetches': 5,      # concurrent downloads
    'refreshRate': 60,              # seconds between polling sweeps (streaming off or down)
    'minFreeDiskBytes': 0,
}


class LargeSegmentsConfig(object):
    """Validated, immutable view of the ``largeSegments`` config block."""

    __slots__ = ('engine', 'memory_max_keys', 'storage_path', 'full_check_interval',
                 'verification', 'prefer_sqlite_artifact', 'max_concurrent_syncs',
                 'max_concurrent_fetches', 'refresh_rate', 'min_free_disk_bytes', 'configured')

    def __init__(self, raw=None):
        self.configured = raw is not None
        raw = dict(raw or {})
        unknown = set(raw) - set(_DEFAULTS)
        if unknown:
            _LOGGER.warning('largeSegments: ignoring unknown option(s): %s', ', '.join(sorted(unknown)))
        merged = dict(_DEFAULTS)
        merged.update({k: v for k, v in raw.items() if k in _DEFAULTS})
        self.engine = merged['engine']
        memory = dict(_DEFAULTS['memory'])
        memory.update(merged['memory'] or {})
        self.memory_max_keys = self._positive_int('memory.maxKeys', memory.get('maxKeys'), _DEFAULTS['memory']['maxKeys'])
        self.storage_path = merged['storagePath']
        self.full_check_interval = self._positive_int(
            'fullCheckInterval', merged['fullCheckInterval'], _DEFAULTS['fullCheckInterval'])
        verification = str(merged['verification']).lower()
        if verification not in ('full', 'quick'):
            _LOGGER.warning("largeSegments.verification must be 'full' or 'quick', using 'full'")
            verification = 'full'
        self.verification = verification
        self.prefer_sqlite_artifact = bool(merged['preferSqliteArtifact'])
        self.max_concurrent_syncs = self._positive_int('maxConcurrentSyncs', merged['maxConcurrentSyncs'], 2)
        self.max_concurrent_fetches = self._positive_int('maxConcurrentFetches', merged['maxConcurrentFetches'], 5)
        self.refresh_rate = max(5, self._positive_int('refreshRate', merged['refreshRate'], 60))
        self.min_free_disk_bytes = max(0, int(merged['minFreeDiskBytes'] or 0))

    @staticmethod
    def _positive_int(name, value, default):
        try:
            value = int(value)
        except (TypeError, ValueError):
            value = 0
        if value <= 0:
            _LOGGER.warning('largeSegments.%s must be a positive integer, using %s', name, default)
            return default
        return value

    @property
    def enabled(self):
        """Large segments are off unless the ``largeSegments`` block is supplied (SDK spec sec. 5): no block means no
        engine resolution, no syncing and nothing to misconfigure. There is no ``enabled`` option."""
        return self.configured

    @property
    def uses_memory(self):
        return self.engine == ENGINE_MEMORY
