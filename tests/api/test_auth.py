"""Auth API tests module."""
import base64
import json

import pytest
import unittest.mock as mock

from splitio.api import auth, client, APIException
from splitio.client.util import get_metadata
from splitio.client.config import DEFAULT_CONFIG
from splitio.version import __version__
from splitio.engine.telemetry import TelemetryStorageProducer, TelemetryStorageProducerAsync
from splitio.storage.inmemmory import InMemoryTelemetryStorage, InMemoryTelemetryStorageAsync


def _jwt(claims):
    def enc(obj):
        return base64.urlsafe_b64encode(json.dumps(obj).encode()).decode().rstrip('=')
    return '%s.%s.sig' % (enc({'alg': 'HS256'}), enc(claims))


CHANNELS = {'org_env_rules': ['subscribe'], 'org_env_ls': ['subscribe'],
            'control_pri': ['subscribe', 'channel-metadata:publishers']}
TOKEN = _jwt({'exp': 1602088127, 'iat': 1602084527, 'x-ably-capability': json.dumps(CHANNELS)})
PAYLOAD = json.dumps({'token': TOKEN, 'config': {'streaming': {'enabled': True, 'delay': 60}}})
HEADERS = {
    'SplitSDKVersion': 'python-%s' % __version__,
    'SplitSDKMachineIP': '123.123.123.123',
    'SplitSDKMachineName': 'some_machine_name'
}


def _metadata():
    cfg = DEFAULT_CONFIG.copy()
    cfg.update({'IPAddressesEnabled': True, 'machineName': 'some_machine_name', 'machineIp': '123.123.123.123'})
    return get_metadata(cfg)


def _producer():
    return TelemetryStorageProducer(InMemoryTelemetryStorage()).get_telemetry_runtime_producer()


class CapabilitiesTests(object):
    """Server-side capability sets (backend spec sec. 9.4)."""

    def test_without_large_segments(self):
        assert auth.server_side_capabilities(False) == ['sdk', 'flags-ss']

    def test_with_large_segments(self):
        assert auth.server_side_capabilities(True) == ['sdk', 'flags-ss', 'large-segments']


class AuthAPITests(object):
    """Auth API test cases."""

    def test_auth(self, mocker):
        """v3/auth with the default capabilities, parsed into a Token."""
        httpclient = mocker.Mock(spec=client.HttpClient)
        httpclient.get.return_value = client.HttpResponse(200, PAYLOAD, {})
        auth_api = auth.AuthAPI(httpclient, 'some_api_key', _metadata(), _producer())
        response = auth_api.authenticate()

        assert response.push_enabled is True
        assert response.token == TOKEN
        assert response.channels == CHANNELS
        assert response.exp == 1602088127

        call_made = httpclient.get.mock_calls[0]
        assert call_made[1] == ('auth', 'v3/auth', 'some_api_key')
        assert call_made[2]['query'] == {'s': '1.3', 'capabilities': 'sdk,flags-ss'}
        assert call_made[2]['extra_headers'] == HEADERS

        httpclient.reset_mock()
        httpclient.get.side_effect = client.HttpClientException('some_message')
        with pytest.raises(APIException):
            auth_api.authenticate()

    def test_auth_with_large_segments(self, mocker):
        httpclient = mocker.Mock(spec=client.HttpClient)
        httpclient.get.return_value = client.HttpResponse(200, PAYLOAD, {})
        auth_api = auth.AuthAPI(httpclient, 'k', _metadata(), _producer(), auth.server_side_capabilities(True))
        auth_api.authenticate()
        assert httpclient.get.mock_calls[0][2]['query'] == {'s': '1.3', 'capabilities': 'sdk,flags-ss,large-segments'}

    def test_rejection_is_recorded_and_raised(self, mocker):
        httpclient = mocker.Mock(spec=client.HttpClient)
        httpclient.get.return_value = client.HttpResponse(401, 'nope', {})
        producer = mocker.Mock()
        auth_api = auth.AuthAPI(httpclient, 'k', _metadata(), producer)
        with pytest.raises(APIException) as exc_info:
            auth_api.authenticate()
        assert exc_info.value.status_code == 401
        producer.record_auth_rejections.assert_called_once_with()

    def test_server_error_is_raised_without_recording_a_rejection(self, mocker):
        httpclient = mocker.Mock(spec=client.HttpClient)
        httpclient.get.return_value = client.HttpResponse(500, 'boom', {})
        producer = mocker.Mock()
        auth_api = auth.AuthAPI(httpclient, 'k', _metadata(), producer)
        with pytest.raises(APIException) as exc_info:
            auth_api.authenticate()
        assert exc_info.value.status_code == 500
        producer.record_auth_rejections.assert_not_called()

    @pytest.mark.parametrize('body', ['not json', '{}', '{"token": "no-dots"}'])
    def test_invalid_body_is_an_api_exception(self, mocker, body):
        httpclient = mocker.Mock(spec=client.HttpClient)
        httpclient.get.return_value = client.HttpResponse(200, body, {})
        auth_api = auth.AuthAPI(httpclient, 'k', _metadata(), _producer())
        with pytest.raises(APIException, match='invalid auth response'):
            auth_api.authenticate()

    def test_empty_capabilities_fall_back_to_the_default(self, mocker):
        httpclient = mocker.Mock(spec=client.HttpClient)
        httpclient.get.return_value = client.HttpResponse(200, PAYLOAD, {})
        auth.AuthAPI(httpclient, 'k', _metadata(), _producer(), []).authenticate()
        assert httpclient.get.mock_calls[0][2]['query']['capabilities'] == 'sdk,flags-ss'


class AuthAPIAsyncTests(object):
    """Auth async API test cases."""

    @pytest.mark.asyncio
    async def test_auth(self, mocker):
        """v3/auth with large segments, parsed into a Token."""
        httpclient = mocker.Mock(spec=client.HttpClientAsync)
        telemetry_runtime_producer = TelemetryStorageProducerAsync(
            InMemoryTelemetryStorageAsync()).get_telemetry_runtime_producer()
        auth_api = auth.AuthAPIAsync(httpclient, 'some_api_key', _metadata(), telemetry_runtime_producer,
                                     auth.server_side_capabilities(True))
        calls = []

        async def get(verb, url, key, extra_headers=None, query=None):
            calls.append((verb, url, key, extra_headers, query))
            return client.HttpResponse(200, PAYLOAD, {})

        httpclient.get = get
        response = await auth_api.authenticate()
        assert response.push_enabled is True
        assert response.token == TOKEN
        assert response.channels == CHANNELS
        assert calls == [('auth', 'v3/auth', 'some_api_key', HEADERS,
                          {'s': '1.3', 'capabilities': 'sdk,flags-ss,large-segments'})]

        async def raise_exception(*args, **kwargs):
            raise client.HttpClientException('some_message')

        httpclient.get = raise_exception
        with pytest.raises(APIException):
            await auth_api.authenticate()

    @pytest.mark.asyncio
    async def test_rejection_is_recorded_and_raised(self, mocker):
        httpclient = mocker.Mock(spec=client.HttpClientAsync)
        producer = mocker.Mock()
        producer.record_auth_rejections = mock.AsyncMock()
        auth_api = auth.AuthAPIAsync(httpclient, 'k', _metadata(), producer)

        async def get(*args, **kwargs):
            return client.HttpResponse(403, 'nope', {})

        httpclient.get = get
        with pytest.raises(APIException) as exc_info:
            await auth_api.authenticate()
        assert exc_info.value.status_code == 403
        producer.record_auth_rejections.assert_awaited_once_with()
