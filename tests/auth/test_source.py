"""Shared token source tests (sdk-spec/auth-token-source.md)."""
#pylint:disable=no-self-use,protected-access
import asyncio
import threading
import time

import pytest

from splitio.api import APIException
from splitio.auth import AuthError, Grant, TokenSource, TokenSourceAsync
from splitio.auth.core import needs_refresh, retryable_status, supersedes
from splitio.models.token import Token


class FakeAuth(object):
    """authenticate() hands out a new token each call, expiring ``ttl`` after the fake clock."""

    def __init__(self, clock, ttl=3600, delay=0.0):
        self.clock = clock
        self.ttl = ttl
        self.delay = delay
        self.calls = 0
        self.error = None
        self._lock = threading.Lock()

    def authenticate(self):
        if self.delay:
            time.sleep(self.delay)
        with self._lock:
            self.calls += 1
            n = self.calls
        if self.error is not None:
            raise self.error
        now = self.clock()
        return Token(True, 'jwt-%d' % n, {}, now + self.ttl, now)


class Clock(object):
    def __init__(self, now=1000.0):
        self.now = now

    def __call__(self):
        return self.now


class CoreTests(object):
    def test_needs_refresh(self):
        grant = Grant('j', 1000, None)
        assert needs_refresh(None, 0)
        assert not needs_refresh(grant, 939)
        assert needs_refresh(grant, 940)          # inside the 60 s margin
        assert needs_refresh(grant, 940, margin=0) is False

    def test_supersedes(self):
        assert supersedes(Grant('a', 5, None), None)
        assert supersedes(Grant('a', 5, None), Grant('b', 5, None))
        assert not supersedes(Grant('a', 4, None), Grant('b', 5, None))

    @pytest.mark.parametrize('status,expected', [(None, True), (500, True), (503, True), (408, True), (429, True),
                                                 (400, False), (401, False), (403, False), (404, False)])
    def test_retryable_status(self, status, expected):
        assert retryable_status(status) is expected

    def test_auth_error_fields(self):
        err = AuthError('boom', 401, False)
        assert (err.reason, err.status, err.retryable, str(err)) == ('boom', 401, False, 'boom')


class TokenSourceTests(object):
    def test_current_caches_until_margin(self):
        clock = Clock()
        api = FakeAuth(clock)
        source = TokenSource(api, clock=clock)
        first = source.current()
        assert source.current() is first and api.calls == 1
        clock.now += 3600 - 61
        assert source.current() is first
        clock.now += 2                               # 59 s left: inside the margin
        assert source.current().jwt == 'jwt-2' and api.calls == 2

    def test_grant_carries_response(self):
        clock = Clock()
        source = TokenSource(FakeAuth(clock), clock=clock)
        grant = source.current()
        assert (grant.jwt, grant.expires_at) == ('jwt-1', 1000 + 3600)
        assert isinstance(grant.response, Token) and grant.response.push_enabled

    def test_concurrent_current_is_single_flight(self):
        clock = Clock()
        api = FakeAuth(clock, delay=0.2)
        source = TokenSource(api, clock=clock)
        results = []
        threads = [threading.Thread(target=lambda: results.append(source.current())) for _ in range(8)]
        for t in threads:
            t.start()
        for t in threads:
            t.join()
        assert api.calls == 1
        assert {g.jwt for g in results} == {'jwt-1'}

    def test_refresh_fetches_when_stale_is_current(self):
        clock = Clock()
        api = FakeAuth(clock)
        source = TokenSource(api, clock=clock)
        old = source.current()
        new = source.refresh(old)
        assert new.jwt == 'jwt-2' and api.calls == 2

    def test_refresh_with_replaced_grant_makes_no_call(self):
        clock = Clock()
        api = FakeAuth(clock)
        source = TokenSource(api, clock=clock)
        old = source.current()
        newer = source.refresh(old)                  # somebody else (e.g. large segments) refreshed
        assert source.refresh(old) is newer          # ... so a second consumer holding ``old`` just gets it
        assert api.calls == 2

    def test_refresh_without_stale_fetches(self):
        clock = Clock()
        api = FakeAuth(clock)
        source = TokenSource(api, clock=clock)
        assert source.refresh(None).jwt == 'jwt-1'

    def test_refresh_replaced_but_expiring_grant_fetches(self):
        clock = Clock()
        api = FakeAuth(clock)
        source = TokenSource(api, clock=clock)
        old = source.current()
        source.refresh(old)
        clock.now += 3600 - 10
        assert source.refresh(old).jwt == 'jwt-3'

    def test_on_refresh_fires_once_per_auth_call(self):
        clock = Clock()
        api = FakeAuth(clock)
        source = TokenSource(api, clock=clock)
        seen = []
        source.on_refresh(lambda g: seen.append(g.jwt))
        old = source.current()
        source.current()                              # cache hit
        source.refresh(source.refresh(old))
        assert seen == ['jwt-1', 'jwt-2', 'jwt-3'] and api.calls == 3

    def test_failing_callback_does_not_break_refresh(self):
        clock = Clock()
        source = TokenSource(FakeAuth(clock), clock=clock)

        def boom(_):
            raise RuntimeError('x')
        source.on_refresh(boom)
        assert source.current().jwt == 'jwt-1'

    def test_earlier_grant_does_not_replace_cached(self):
        clock = Clock()
        api = FakeAuth(clock)
        source = TokenSource(api, clock=clock)
        first = source.current()
        api.ttl = 100                                 # the next one expires earlier
        assert source.refresh(first) is first

    @pytest.mark.parametrize('status,retryable', [(401, False), (500, True), (-1, True)])
    def test_api_errors_become_auth_errors(self, status, retryable):
        clock = Clock()
        api = FakeAuth(clock)
        api.error = APIException('nope', status)
        source = TokenSource(api, clock=clock)
        with pytest.raises(AuthError) as exc:
            source.current()
        assert exc.value.retryable is retryable
        assert exc.value.status == (None if status == -1 else status)

    def test_does_not_retry_by_itself(self):
        clock = Clock()
        api = FakeAuth(clock)
        api.error = APIException('nope', 500)
        source = TokenSource(api, clock=clock)
        with pytest.raises(AuthError):
            source.current()
        assert api.calls == 1

    def test_unusable_response(self):
        class Empty(object):
            def authenticate(self):
                return Token(True, '', {}, None, None)
        with pytest.raises(AuthError):
            TokenSource(Empty()).current()


class TokenSourceAsyncTests(object):
    @pytest.mark.asyncio
    async def test_tasks_and_thread_share_one_call(self):
        clock = Clock()
        api = FakeAuth(clock, delay=0.2)
        source = TokenSource(api, clock=clock)
        view = TokenSourceAsync(source)
        thread_result = []
        thread = threading.Thread(target=lambda: thread_result.append(source.current()))
        thread.start()
        grants = await asyncio.gather(*[view.current() for _ in range(5)])
        thread.join()
        assert api.calls == 1
        assert {g.jwt for g in grants} == {'jwt-1'} and thread_result[0].jwt == 'jwt-1'

    @pytest.mark.asyncio
    async def test_cancelling_a_waiter_does_not_cancel_the_refresh(self):
        clock = Clock()
        api = FakeAuth(clock, delay=0.3)
        source = TokenSource(api, clock=clock)
        view = TokenSourceAsync(source)
        task = asyncio.get_running_loop().create_task(view.current())
        await asyncio.sleep(0.05)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
        await asyncio.sleep(0.4)
        assert api.calls == 1
        assert source.current().jwt == 'jwt-1' and api.calls == 1   # the refresh finished and was cached

    @pytest.mark.asyncio
    async def test_event_loop_not_blocked(self):
        clock = Clock()
        source = TokenSource(FakeAuth(clock, delay=0.5), clock=clock)
        view = TokenSourceAsync(source)
        ticks = []

        async def ticker():
            for _ in range(10):
                await asyncio.sleep(0.02)
                ticks.append(1)
        await asyncio.gather(view.current(), ticker())
        assert len(ticks) == 10

    @pytest.mark.asyncio
    async def test_refresh_and_on_refresh_callback(self):
        clock = Clock()
        api = FakeAuth(clock)
        source = TokenSource(api, clock=clock)
        view = TokenSourceAsync(source)
        seen = []

        async def callback(grant):
            seen.append(grant.jwt)
        view.on_refresh(callback)
        first = await view.current()
        second = await view.refresh(first)
        await asyncio.sleep(0.05)
        assert second.jwt == 'jwt-2' and seen == ['jwt-1', 'jwt-2'] and view.source is source


def _jwt(env='env-1'):
    import base64, json
    body = base64.urlsafe_b64encode(json.dumps({'x-fme-envId': env}).encode()).decode().rstrip('=')
    return 'h.%s.s' % body


class EnvIdTests(object):
    def test_env_id_comes_from_the_jwt_claim(self):
        from splitio.models.token import from_raw_v3
        token = from_raw_v3({'token': _jwt('env-9'), 'config': {'streaming': {'enabled': False}}})
        assert token.env_id == 'env-9'

    def test_malformed_jwt_is_rejected(self):
        from splitio.models.token import from_raw_v3
        with pytest.raises(ValueError):
            from_raw_v3({'token': 'not-a-jwt'})
