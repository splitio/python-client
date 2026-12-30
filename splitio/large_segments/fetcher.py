"""RFD client and content downloader (protocol spec sec. 7.2, sec. 7.4.1).

The RFD goes through the SDK's ``HttpClient``. Content URLs are streamed with ``requests`` into a temporary file
while the byte count and SHA-256 are computed, and are verified against ``s`` / ``h`` before anything is built from
them. ``c = 1`` (gzip) is decompressed while streaming lines; any other ``c`` is reported as ``compression_unsupported``.
"""
import base64
import contextlib
import gzip
import hashlib
import json
import logging
import os
import zlib
import tempfile
import time
from urllib.parse import quote

import requests

from splitio.api.client import HttpClientException, SDK_URL

_LOGGER = logging.getLogger(__name__)

CHUNK = 1 << 16
SUPPORTED_MAJOR = '2'

T_EMPTY = 'LS_EMPTY'
T_NEW_DEFINITION = 'LS_NEW_DEFINITION'


COMPRESSION_GZIP = 1
GZIP_MAGIC = b'\x1f\x8b'
# Backend spec §9.1: GET /api/v2/largeSegmentRFD/:name?since=<cn>
RFD_PATH = 'v2/largeSegmentRFD'
# Backend spec D19 / SDK spec protocol sec. 6: ``u`` is a template for the configured SDK URL.
SDK_URL_PLACEHOLDER = '{{SDK_URL}}'
TEMPLATE_MARK = '{{'


def resolve_url(template, sdk_url):
    """Resolve a file object's ``u`` against the configured SDK URL, at fetch time.

    Returns ``(url, authenticated)``. A template that starts with the placeholder is resolved literally (trailing
    ``/`` of the SDK URL trimmed) and is fetched with the JWT. A URL with no ``{{`` at all (presigned escape hatch)
    is used as is, without credentials. Anything else containing ``{{`` is invalid: ``FetchError('url_invalid')``.
    """
    if template.startswith(SDK_URL_PLACEHOLDER):
        rest = template[len(SDK_URL_PLACEHOLDER):]
        if TEMPLATE_MARK in rest:
            raise FetchError('url_invalid', detail='unresolved placeholder in %r' % template)
        return sdk_url.rstrip('/') + rest, True
    if TEMPLATE_MARK in template:
        raise FetchError('url_invalid', detail='unresolved placeholder in %r' % template)
    return template, False


class FetchError(Exception):
    """A typed fetch failure. ``reason`` feeds metrics and logs; ``retry_after`` is in seconds (or None)."""

    def __init__(self, reason, status=None, retry_after=None, detail=''):
        super(FetchError, self).__init__('%s%s' % (reason, ': ' + detail if detail else ''))
        self.reason = reason
        self.status = status
        self.retry_after = retry_after


class FileObject(object):
    """One ``sn`` / ``sa`` / ``dl[]`` file object of the DTO (backend spec sec. 9.3)."""

    __slots__ = ('url', 'format', 'compression', 'size', 'hash', 'keys', 'sc', 'tc')

    def __init__(self, raw):
        try:
            self.url = raw['u']
            self.format = int(raw['f'])
            self.compression = int(raw.get('c', 0))
        except (KeyError, TypeError, ValueError) as exc:
            raise FetchError('dto_malformed', detail='file object without u / f') from exc
        self.size = raw.get('s')
        self.hash = raw.get('h')
        self.keys = raw.get('k')
        self.sc = raw.get('sc')
        self.tc = raw.get('tc')
        if self.compression != 0 and not self.hash:
            raise FetchError('dto_malformed', detail='compressed file without h')


class Definition(object):
    """Parsed v2 RFD (``200``)."""

    __slots__ = ('name', 'type', 'cn', 'sn', 'sa', 'dl', 'notification_delay_ms')

    def __init__(self, raw):
        version = str(raw.get('v', ''))
        if version.split('.')[0] != SUPPORTED_MAJOR:
            raise FetchError('dto_version', detail='v=%r' % version)
        self.type = raw.get('t')
        if self.type not in (T_EMPTY, T_NEW_DEFINITION):
            raise FetchError('dto_type', detail='t=%r' % self.type)
        try:
            self.name = raw['n']
            self.cn = int(raw['cn'])
        except (KeyError, TypeError, ValueError) as exc:
            raise FetchError('dto_malformed', detail='missing n / cn') from exc
        self.sn = FileObject(raw['sn']) if raw.get('sn') else None
        self.sa = [FileObject(f) for f in (raw.get('sa') or []) if isinstance(f, dict) and f.get('f') == 3]
        self.dl = [FileObject(f) for f in (raw.get('dl') or [])]
        self.notification_delay_ms = (raw.get('i') or 0)


class Downloaded(object):
    """A verified file in a temp location. ``lines()`` yields ``\\n``-split ``bytes`` lines; ``close()`` deletes it."""

    def __init__(self, path, size, compression=0, seconds=0.0):
        self.path = path
        self.size = size                # bytes on the wire
        self.compression = compression
        self.seconds = seconds          # download wall time

    def lines(self):
        """Split on ``\\n`` only (a stray ``\\r`` stays in the key and is rejected by the key rules).
        A gzip file (``c = 1``) is decompressed on the fly; a damaged stream raises ``format_mismatch``."""
        opener = gzip.open if self.compression == COMPRESSION_GZIP else open
        try:
            with opener(self.path, 'rb') as handle:
                pending = b''
                while True:
                    chunk = handle.read(CHUNK)
                    if not chunk:
                        break
                    pending += chunk
                    *complete, pending = pending.split(b'\n')
                    for line in complete:
                        yield line
                if pending:
                    yield pending
        except (EOFError, zlib.error, gzip.BadGzipFile) as exc:
            raise FetchError('format_mismatch', detail='bad gzip stream: %s' % exc) from exc

    def close(self):
        with contextlib.suppress(OSError):
            os.unlink(self.path)


class LargeSegmentFetcher(object):
    """RFD + content access with ``401`` re-authentication (once per request)."""

    def __init__(self, http_client, token_source, sdk_key, headers=None, proxies=None, timeout=30, tmp_dir=None):
        self._client = http_client
        self._sdk_url = getattr(http_client, 'sdk_url', None) or SDK_URL
        self._tokens = token_source
        self._sdk_key = sdk_key
        self._headers = headers or {}
        self._proxies = proxies or {}
        self._timeout = timeout
        self._tmp_dir = tmp_dir

    def _grant(self, rejected, attempt):
        """The grant for this attempt: the source's current one, or a newer one than ``rejected`` (a 401)."""
        return self._tokens.current() if attempt == 0 else self._tokens.refresh(rejected)

    def set_tmp_dir(self, path):
        self._tmp_dir = path

    # ---- RFD -------------------------------------------------------------------------------------------------

    def fetch_definition(self, name, since):
        """Return a ``Definition``, or None on ``304``. Raises FetchError."""
        query = {'since': since} if since is not None else None
        path = '%s/%s' % (RFD_PATH, quote(name, safe=''))
        grant = None
        for attempt in (0, 1):
            grant = self._grant(grant, attempt)
            headers = dict(self._headers)
            headers['Authorization'] = 'Bearer ' + grant.jwt
            try:
                response = self._client.get('sdk', path, self._sdk_key, query=query, extra_headers=headers)
            except HttpClientException as exc:
                raise FetchError('network', detail=str(exc)) from exc
            status = response.status_code
            if status == 304:
                return None
            if status == 401 and attempt == 0:
                continue
            if status == 200:
                try:
                    return Definition(json.loads(response.body))
                except (ValueError, AttributeError) as exc:
                    raise FetchError('dto_malformed', detail=str(exc)) from exc
            raise self._status_error(status, response.headers)
        raise FetchError('unauthorized', 401)  # pragma: no cover

    @staticmethod
    def _status_error(status, headers):
        retry_after = None
        try:
            retry_after = float((headers or {}).get('Retry-After'))
        except (TypeError, ValueError):
            pass
        reason = {400: 'bad_request', 401: 'unauthorized', 403: 'forbidden', 404: 'not_found',
                  429: 'rate_limited'}.get(status, 'server_error' if status >= 500 else 'unexpected_status')
        return FetchError(reason, status, retry_after)

    # ---- content ---------------------------------------------------------------------------------------------

    def download(self, file_object):
        """Stream ``file_object.u`` to a temp file and verify ``s`` and ``h``. Returns ``Downloaded``."""
        if file_object.compression not in (0, COMPRESSION_GZIP):
            raise FetchError('compression_unsupported', detail='c=%d' % file_object.compression)
        url, authenticated = resolve_url(file_object.url, self._sdk_url)
        if not authenticated:
            # an escape-hatch URL authorizes itself: no JWT, no token call, no re-auth on a 401
            return self._download_once(file_object, url, None)
        grant = None
        for attempt in (0, 1):
            grant = self._grant(grant, attempt)
            try:
                return self._download_once(file_object, url, grant.jwt)
            except FetchError as exc:
                if exc.status == 401:
                    _LOGGER.warning('large segment content %s answered 401: if the auth URL and the SDK URL overrides '
                                    'do not point at the same place (both Split, or both the proxy), this is why',
                                    file_object.url)
                    if attempt == 0:
                        continue
                raise
        raise FetchError('unauthorized', 401)  # pragma: no cover

    def _download_once(self, file_object, url, jwt):
        headers = dict(self._headers)
        headers['Accept-Encoding'] = 'identity'
        if jwt is not None:
            headers['Authorization'] = 'Bearer ' + jwt
        else:
            headers.pop('Authorization', None)
        started = time.time()
        try:
            response = requests.get(url, headers=headers, stream=True, timeout=self._timeout,
                                    proxies=self._proxies)
        except requests.exceptions.RequestException as exc:
            raise FetchError('network', detail=str(exc)) from exc
        with contextlib.closing(response):
            if response.status_code != 200:
                raise self._status_error(response.status_code, response.headers)
            fd, path = tempfile.mkstemp(prefix='ls-', suffix='.dl', dir=self._tmp_dir)
            digest, size = hashlib.sha256(), 0
            try:
                with os.fdopen(fd, 'wb') as out:
                    for chunk in response.raw.stream(CHUNK, decode_content=False):
                        digest.update(chunk)
                        size += len(chunk)
                        out.write(chunk)
                    out.flush()
                    os.fsync(out.fileno())
            except (requests.exceptions.RequestException, OSError, Exception) as exc:  # pylint: disable=broad-except
                with contextlib.suppress(OSError):
                    os.unlink(path)
                raise FetchError('network', detail=str(exc)) from exc
        try:
            self._verify(file_object, size, digest)
            self._check_magic(file_object, path)
        except FetchError:
            with contextlib.suppress(OSError):
                os.unlink(path)
            raise
        return Downloaded(path, size, file_object.compression, time.time() - started)

    @staticmethod
    def _check_magic(file_object, path):
        """Protocol sec. 7.4.1 step 5: ``c = 1`` must start with ``1f 8b``, ``c = 0`` must not.
        Pre-rollout definitions (``c = 0``, no ``h``) skip the sniff."""
        if file_object.compression == 0 and not file_object.hash:
            return
        try:
            with open(path, 'rb') as handle:
                gzipped = handle.read(2) == GZIP_MAGIC
        except OSError as exc:
            raise FetchError('network', detail=str(exc)) from exc
        if gzipped != (file_object.compression == COMPRESSION_GZIP):
            raise FetchError('format_mismatch', detail='c=%d but gzip magic is %s' % (file_object.compression, gzipped))

    @staticmethod
    def _verify(file_object, size, digest):
        if file_object.size is not None and size != file_object.size:
            raise FetchError('size_mismatch', detail='got %d, expected %s' % (size, file_object.size))
        if file_object.hash:
            if base64.b64encode(digest.digest()).decode('ascii') != file_object.hash:
                raise FetchError('hash_mismatch')
