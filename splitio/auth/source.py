"""The one place that calls ``v3/auth`` (sdk-spec/auth-token-source.md): cached, single flight, conditional refresh."""
import logging
import threading
import time

from splitio.api import APIException
from splitio.auth.core import AuthError, Grant, REFRESH_MARGIN, needs_refresh, retryable_status, supersedes

_LOGGER = logging.getLogger(__name__)


class TokenSource(object):
    """Hands out the current grant and refreshes it on demand. It never retries by itself."""

    def __init__(self, auth_api, clock=time.time, margin=REFRESH_MARGIN):
        """
        :param auth_api: object whose ``authenticate()`` returns a ``splitio.models.token.Token`` (synchronous).
        """
        self._api = auth_api
        self._clock = clock
        self._margin = margin
        self._lock = threading.Lock()
        self._grant = None
        self._callbacks = []

    def on_refresh(self, callback):
        """Register ``callback(grant)``, called once per actual auth call (not for cache hits)."""
        self._callbacks.append(callback)

    def current(self):
        """The cached grant; fetches first when there is none or it expires within the margin."""
        with self._lock:
            if not needs_refresh(self._grant, self._clock(), self._margin):
                return self._grant
            grant = self._fetch()
        self._notify(grant)
        return grant

    def refresh(self, stale):
        """A grant newer than ``stale``: the cached one when somebody already replaced it, otherwise a fresh one."""
        with self._lock:
            cached = self._grant
            if (cached is not None and stale is not None and cached.jwt != stale.jwt
                    and not needs_refresh(cached, self._clock(), self._margin)):
                return cached
            grant = self._fetch()
        self._notify(grant)
        return grant

    def _fetch(self):
        try:
            token = self._api.authenticate()
        except APIException as exc:
            status = exc.status_code if exc.status_code != -1 else None
            raise AuthError('auth failed: %s' % exc, status, retryable_status(status)) from exc
        if token is None or not token.token or token.exp is None:
            raise AuthError('auth response carries no usable token', None, True)
        grant = Grant(token.token, float(token.exp), token)
        if supersedes(grant, self._grant):
            self._grant = grant
        else:
            _LOGGER.debug('auth: discarding a grant that expires before the cached one')
        return self._grant

    def _notify(self, grant):
        for callback in list(self._callbacks):
            try:
                callback(grant)
            except Exception:  # pylint:disable=broad-except
                _LOGGER.error('token refresh callback failed', exc_info=True)
