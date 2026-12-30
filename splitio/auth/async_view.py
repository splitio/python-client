"""Awaitable view over the (synchronous) TokenSource for the asyncio SDK: there is a single token and a single lock."""
import asyncio
import logging

_LOGGER = logging.getLogger(__name__)


class TokenSourceAsync(object):
    """Runs the source's blocking calls in the loop's executor. Cancelling a waiter does not cancel the refresh."""

    def __init__(self, source, loop=None):
        self._source = source
        self._loop = loop or asyncio.get_running_loop()

    @property
    def source(self):
        return self._source

    async def current(self):
        return await self._loop.run_in_executor(None, self._source.current)

    async def refresh(self, stale):
        return await self._loop.run_in_executor(None, self._source.refresh, stale)

    def on_refresh(self, callback):
        """Register the coroutine function ``callback(grant)``; it runs on the loop whichever thread refreshed."""
        def trampoline(grant):
            future = asyncio.run_coroutine_threadsafe(callback(grant), self._loop)
            future.add_done_callback(_log_failure)
        self._source.on_refresh(trampoline)


def _log_failure(future):
    if not future.cancelled() and future.exception() is not None:
        _LOGGER.error('token refresh callback failed', exc_info=future.exception())
