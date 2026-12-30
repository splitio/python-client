"""Push managers fed by the shared token source."""
#pylint:disable=no-self-use,protected-access
import time
from queue import Queue

import pytest

from splitio.api import APIException
from splitio.auth import AuthError, TokenSource, TokenSourceAsync
from splitio.engine.telemetry import TelemetryStorageProducer, TelemetryStorageProducerAsync
from splitio.models.token import Token
from splitio.push.manager import PushManager, PushManagerAsync, _TOKEN_REFRESH_GRACE_PERIOD
from splitio.push.splitsse import SplitSSEClient, SplitSSEClientAsync
from splitio.push.status_tracker import Status
from splitio.storage.inmemmory import InMemoryTelemetryStorage, InMemoryTelemetryStorageAsync
from splitio.optional.loaders import asyncio


class Api(object):
    def __init__(self, push_enabled=True, ttl=3600):
        self.calls = 0
        self.push_enabled = push_enabled
        self.ttl = ttl
        self.error = None

    def authenticate(self):
        self.calls += 1
        if self.error is not None:
            raise self.error
        now = time.time()
        return Token(self.push_enabled, 'jwt-%d' % self.calls, {}, now + self.ttl, now)


def _sync_manager(mocker, api, source=None):
    sse = mocker.Mock(spec=SplitSSEClient)
    sse.start.return_value = True
    mocker.patch('splitio.push.manager.SplitSSEClient', new=mocker.Mock(return_value=sse))
    timer = mocker.Mock()
    mocker.patch('splitio.push.manager.Timer', new=timer)
    producer = TelemetryStorageProducer(InMemoryTelemetryStorage()).get_telemetry_runtime_producer()
    feedback = Queue()
    source = source or TokenSource(api)
    manager = PushManager(source, mocker.Mock(), feedback, mocker.Mock(), producer)
    return manager, sse, timer, feedback, source


class PushManagerWithSourceTests(object):
    def test_first_connection_uses_current_and_counts_one_refresh(self, mocker):
        api = Api()
        manager, sse, timer, _, _ = _sync_manager(mocker, api)
        manager._trigger_connection_flow()
        assert api.calls == 1
        assert sse.start.call_args[0][0].token == 'jwt-1'

    def test_refresh_timer_counts_from_expiry_not_token_length(self, mocker):
        api = Api(ttl=3600)
        manager, _, timer, _, source = _sync_manager(mocker, api)
        grant = source.current()                       # issued a while ago by somebody else
        grant_exp = grant.expires_at
        mocker.patch('splitio.push.manager.time.time', return_value=grant_exp - 1000)
        manager._trigger_connection_flow()
        period = timer.call_args[0][0]
        assert period == pytest.approx(1000 - _TOKEN_REFRESH_GRACE_PERIOD)

    def test_reconnect_asks_for_a_newer_grant(self, mocker):
        api = Api()
        manager, sse, _, _, _ = _sync_manager(mocker, api)
        manager._trigger_connection_flow()
        manager._trigger_connection_flow()
        assert api.calls == 2
        assert sse.start.call_args[0][0].token == 'jwt-2'

    def test_reconnect_reuses_a_grant_somebody_else_refreshed(self, mocker):
        api = Api()
        manager, sse, _, _, source = _sync_manager(mocker, api)
        manager._trigger_connection_flow()             # jwt-1
        source.refresh(source.current())               # e.g. large segments renewed it: jwt-2
        manager._trigger_connection_flow()
        assert api.calls == 2                          # push did not authenticate again
        assert sse.start.call_args[0][0].token == 'jwt-2'

    def test_auth_error_is_retryable_feedback(self, mocker):
        api = Api()
        api.error = APIException('down', 500)
        manager, sse, _, feedback, _ = _sync_manager(mocker, api)
        manager._trigger_connection_flow()
        assert feedback.get() == Status.PUSH_RETRYABLE_ERROR
        sse.start.assert_not_called()

    def test_push_disabled_is_non_retryable(self, mocker):
        manager, sse, _, feedback, _ = _sync_manager(mocker, Api(push_enabled=False))
        manager._trigger_connection_flow()
        assert feedback.get() == Status.PUSH_NONRETRYABLE_ERROR
        sse.start.assert_not_called()

    def test_token_refreshes_counted_per_auth_call_including_foreign_ones(self, mocker):
        api = Api()
        manager, _, _, _, source = _sync_manager(mocker, api)
        record = mocker.patch.object(manager._telemetry_runtime_producer, 'record_token_refreshes')
        source.current()                               # a large segments fetch
        manager._trigger_connection_flow()             # push reuses it: no new call
        assert record.call_count == 1


class PushManagerAsyncWithSourceTests(object):
    @pytest.mark.asyncio
    async def test_connect_reconnect_and_counting(self, mocker):
        api = Api()
        source = TokenSource(api)
        producer = TelemetryStorageProducerAsync(await InMemoryTelemetryStorageAsync.create()).get_telemetry_runtime_producer()
        feedback = asyncio.Queue()
        sse = mocker.Mock(spec=SplitSSEClientAsync)
        events = mocker.AsyncMock()
        events.__aiter__ = lambda self: self
        events.__anext__ = mocker.AsyncMock(side_effect=StopAsyncIteration)
        sse.start.return_value = events
        mocker.patch('splitio.push.manager.SplitSSEClientAsync', new=mocker.Mock(return_value=sse))
        refreshed = mocker.patch.object(producer, 'record_token_refreshes', new=mocker.AsyncMock())
        manager = PushManagerAsync(TokenSourceAsync(source), mocker.Mock(), feedback, mocker.Mock(), producer)
        first = await manager._get_auth_token()
        second = await manager._get_auth_token()
        await asyncio.sleep(0.05)
        assert (first.token, second.token) == ('jwt-1', 'jwt-2')
        assert api.calls == 2 and refreshed.await_count == 2

    @pytest.mark.asyncio
    async def test_auth_failure_and_push_disabled(self, mocker):
        from splitio.push import AuthException
        producer = TelemetryStorageProducerAsync(await InMemoryTelemetryStorageAsync.create()).get_telemetry_runtime_producer()
        api = Api()
        api.error = APIException('down', 503)
        feedback = asyncio.Queue()
        manager = PushManagerAsync(TokenSourceAsync(TokenSource(api)), mocker.Mock(), feedback, mocker.Mock(), producer)
        with pytest.raises(AuthException):
            await manager._get_auth_token()
        assert await feedback.get() == Status.PUSH_RETRYABLE_ERROR

        manager = PushManagerAsync(TokenSourceAsync(TokenSource(Api(push_enabled=False))), mocker.Mock(), feedback, mocker.Mock(), producer)
        with pytest.raises(AuthException):
            await manager._get_auth_token()
        assert await feedback.get() == Status.PUSH_NONRETRYABLE_ERROR

    @pytest.mark.asyncio
    async def test_refresh_wait_counts_from_expiry(self, mocker):
        source = TokenSource(Api())
        producer = TelemetryStorageProducerAsync(await InMemoryTelemetryStorageAsync.create()).get_telemetry_runtime_producer()
        manager = PushManagerAsync(TokenSourceAsync(source), mocker.Mock(), asyncio.Queue(), mocker.Mock(), producer)
        token = (await manager._get_auth_token())
        assert manager._time_until_refresh(token) == pytest.approx(3600 - _TOKEN_REFRESH_GRACE_PERIOD, abs=5)
