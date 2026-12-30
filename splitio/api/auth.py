"""Auth API module."""

import logging
import json

from splitio.api import APIException, headers_from_metadata
from splitio.api.commons import headers_from_metadata, record_telemetry
from splitio.spec import SPEC_VERSION
from splitio.util.time import get_current_epoch_time_ms
from splitio.api.client import HttpClientException
from splitio.models.token import from_raw_v3
from splitio.models.telemetry import HTTPExceptionsAndLatencies

_LOGGER = logging.getLogger(__name__)


# ``v3/auth`` capabilities requested by a server-side SDK (backend spec sec. 9.4).
CAPABILITY_SDK = 'sdk'  # sets the feature-flags claim sdk-api requires on JWT-authenticated endpoints (v2 RFD)
CAPABILITY_FLAGS_SS = 'flags-ss'  # control, env-scoped control, ``_rules`` and ``_segments`` channels
CAPABILITY_LARGE_SEGMENTS = 'large-segments'  # ``_ls`` channel; only effective together with ``flags-ss``


def server_side_capabilities(large_segments):
    """Capabilities a server-side SDK sends to ``v3/auth``; ``large-segments`` only when large segments are on."""
    capabilities = [CAPABILITY_SDK, CAPABILITY_FLAGS_SS]
    if large_segments:
        capabilities.append(CAPABILITY_LARGE_SEGMENTS)
    return capabilities


def _v3_query(capabilities):
    """Query string of ``v3/auth``: ``s`` (spec version) and ``capabilities`` (comma separated)."""
    if not capabilities:
        raise ValueError('capabilities are required for v3/auth')
    return {'s': SPEC_VERSION, 'capabilities': ','.join(capabilities)}


def _token_from_body(body):
    """Parse a ``v3/auth`` response body into a Token."""
    try:
        return from_raw_v3(json.loads(body))
    except ValueError as exc:
        raise APIException('invalid auth response: %s' % exc) from exc


class AuthAPI(object):  # pylint: disable=too-few-public-methods
    """Class that uses an httpClient to communicate with the SDK Auth Service API."""

    def __init__(self, client, sdk_key, sdk_metadata, telemetry_runtime_producer, capabilities=None):
        """
        Class constructor.

        :param client: HTTP Client responsble for issuing calls to the backend.
        :type client: HttpClient
        :param sdk_key: User sdk key.
        :type sdk_key: string
        :param sdk_metadata: SDK version & machine name & IP.
        :type sdk_metadata: splitio.client.util.SdkMetadata
        :param capabilities: ``v3/auth`` capabilities (default: server-side SDK without large segments).
        :type capabilities: list[str]
        """
        self._capabilities = list(capabilities) if capabilities else server_side_capabilities(False)
        self._client = client
        self._sdk_key = sdk_key
        self._metadata = headers_from_metadata(sdk_metadata)
        self._telemetry_runtime_producer = telemetry_runtime_producer
        self._client.set_telemetry_data(HTTPExceptionsAndLatencies.TOKEN, self._telemetry_runtime_producer)

    def authenticate(self):
        """
        Perform authentication against ``v3/auth``.

        The returned token carries the JWT (Bearer credential for the large segments RFD and content), its expiry,
        and, when streaming is enabled, the channels to subscribe to.

        :rtype: splitio.models.token.Token
        """
        return self._call('v3/auth', {'query': _v3_query(self._capabilities)}, _token_from_body)

    def _call(self, path, query, parse):
        try:
            response = self._client.get('auth', path, self._sdk_key, extra_headers=self._metadata, **query)
            if 200 <= response.status_code < 300:
                return parse(response.body)

            if (response.status_code >= 400 and response.status_code < 500):
                self._telemetry_runtime_producer.record_auth_rejections()
            raise APIException(response.body, response.status_code)
        except HttpClientException as exc:
            _LOGGER.error('Exception raised while authenticating')
            _LOGGER.debug('Exception information: ', exc_info=True)
            raise APIException('Could not perform authentication.') from exc

class AuthAPIAsync(object):  # pylint: disable=too-few-public-methods
    """Async Class that uses an httpClient to communicate with the SDK Auth Service API."""

    def __init__(self, client, sdk_key, sdk_metadata, telemetry_runtime_producer, capabilities=None):
        """
        Class constructor.

        :param client: HTTP Client responsble for issuing calls to the backend.
        :type client: HttpClient
        :param sdk_key: User sdk key.
        :type sdk_key: string
        :param sdk_metadata: SDK version & machine name & IP.
        :type sdk_metadata: splitio.client.util.SdkMetadata
        :param capabilities: ``v3/auth`` capabilities (default: server-side SDK without large segments).
        :type capabilities: list[str]
        """
        self._capabilities = list(capabilities) if capabilities else server_side_capabilities(False)
        self._client = client
        self._sdk_key = sdk_key
        self._metadata = headers_from_metadata(sdk_metadata)
        self._telemetry_runtime_producer = telemetry_runtime_producer
        self._client.set_telemetry_data(HTTPExceptionsAndLatencies.TOKEN, self._telemetry_runtime_producer)

    async def authenticate(self):
        """
        Perform authentication against ``v3/auth`` (see AuthAPI.authenticate).

        :rtype: splitio.models.token.Token
        """
        return await self._call('v3/auth', {'query': _v3_query(self._capabilities)}, _token_from_body)

    async def _call(self, path, query, parse):
        try:
            response = await self._client.get('auth', path, self._sdk_key, extra_headers=self._metadata, **query)
            if 200 <= response.status_code < 300:
                return parse(response.body)

            if (response.status_code >= 400 and response.status_code < 500):
                await self._telemetry_runtime_producer.record_auth_rejections()
            raise APIException(response.body, response.status_code)
        except HttpClientException as exc:
            _LOGGER.error('Exception raised while authenticating')
            _LOGGER.debug('Exception information: ', exc_info=True)
            raise APIException('Could not perform authentication.') from exc
