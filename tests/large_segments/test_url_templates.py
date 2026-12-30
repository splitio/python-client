"""``{{SDK_URL}}`` templates and escape-hatch URLs (backend spec D19, SDK spec protocol sec. 6)."""
import pytest

from splitio.api.auth import AuthAPI
from splitio.api.client import HttpClient
from splitio.auth import TokenSource
from splitio.client.util import SdkMetadata
from splitio.large_segments.fetcher import FetchError, FileObject, LargeSegmentFetcher, resolve_url
from splitio.large_segments.quiet import NoTelemetry, quiet_client
from tests.large_segments.fake_backend import FakeBackend


@pytest.mark.parametrize('sdk_url, expected', [
    ('https://sdk.split.io/api', 'https://sdk.split.io/api/largeSegments/snapshots/gz/ls/1'),
    ('https://sdk.split.io/api/', 'https://sdk.split.io/api/largeSegments/snapshots/gz/ls/1'),
    ('https://proxy.corp:8443/split/api', 'https://proxy.corp:8443/split/api/largeSegments/snapshots/gz/ls/1'),
])
def test_placeholder_is_resolved_against_the_configured_url(sdk_url, expected):
    assert resolve_url('{{SDK_URL}}/largeSegments/snapshots/gz/ls/1', sdk_url) == (expected, True)


def test_a_url_without_a_placeholder_is_used_as_is_and_unauthenticated():
    url = 'https://bucket.s3.amazonaws.com/x?X-Amz-Signature=abc'
    assert resolve_url(url, 'https://sdk.split.io/api') == (url, False)


@pytest.mark.parametrize('template', [
    '{{SDK_URL}}/a/{{SDK_URL}}/b',        # a second placeholder
    '{{SDK_URL}}/a/{{OTHER}}',            # unknown variable
    '{{OTHER}}/a',                        # unknown variable first
    'https://evil.example/{{SDK_URL}}',   # placeholder not at the start: the JWT must never go there
    'https://x/{{',
])
def test_anything_else_with_braces_is_invalid(template):
    with pytest.raises(FetchError) as exc:
        resolve_url(template, 'https://sdk.split.io/api')
    assert exc.value.reason == 'url_invalid'


def _fetcher(backend, sdk_url):
    http = quiet_client(HttpClient(1000, sdk_url, backend.url, backend.url, backend.url))
    tokens = TokenSource(AuthAPI(http, 'sdk-key', SdkMetadata('1.0', 'host', '1.2.3.4'), NoTelemetry()))
    return LargeSegmentFetcher(http, tokens, 'sdk-key')


@pytest.fixture
def backend():
    backend = FakeBackend()
    backend.segments['ls'] = {'cn': 5, 'keys': ['a1', 'b2']}
    yield backend
    backend.close()


def _download(fetcher):
    definition = fetcher.fetch_definition('ls', None)
    assert definition.sn.url.startswith(('{{SDK_URL}}', 'http://127.0.0.1')), definition.sn.url
    downloaded = fetcher.download(definition.sn)
    try:
        return definition, list(downloaded.lines())
    finally:
        downloaded.close()


def test_the_dto_keeps_the_template_and_the_download_resolves_it_with_the_jwt(backend):
    definition, lines = _download(_fetcher(backend, backend.url))
    assert definition.sn.url == '{{SDK_URL}}/files/ls-5.txt'    # stored as a template, never the resolved URL
    assert lines == [b'a1', b'b2']
    assert backend.content_auth == ['Bearer ' + backend.jwt]


def test_a_sdk_url_override_with_a_prefix_is_honoured(backend):
    backend.prefix = '/split/api'
    # the RFD itself goes through the same prefix, so the whole flow runs behind it
    fetcher = _fetcher(backend, backend.url + '/split/api')
    _, lines = _download(fetcher)
    assert lines == [b'a1', b'b2']
    assert '/split/api/files/ls-5.txt' in backend.requests


def test_an_escape_hatch_url_is_fetched_without_credentials(backend):
    backend.presigned = True
    fetcher = _fetcher(backend, backend.url)
    token_calls = []
    original = fetcher._tokens.current
    fetcher._tokens.current = lambda: token_calls.append(1) or original()
    definition = fetcher.fetch_definition('ls', None)
    token_calls.clear()
    downloaded = fetcher.download(definition.sn)
    downloaded.close()
    assert backend.content_auth == [None]
    assert token_calls == []        # no token needed for a self-authorizing URL


def test_an_invalid_template_is_never_fetched(backend):
    fetcher = _fetcher(backend, backend.url)
    bad = FileObject({'u': '{{SDK_URL}}/files/{{X}}', 'f': 1, 'c': 0})
    with pytest.raises(FetchError) as exc:
        fetcher.download(bad)
    assert exc.value.reason == 'url_invalid'
    assert not any('/files/' in r for r in backend.requests)


def test_a_401_on_content_refreshes_once_and_logs_the_override_hint(backend, caplog):
    fetcher = _fetcher(backend, backend.url)
    definition = fetcher.fetch_definition('ls', None)
    backend.bad_auth_once = True
    with caplog.at_level('WARNING'):
        fetcher.download(definition.sn).close()
    assert 'override' in caplog.text
    assert backend.content_auth[-2:] == ['Bearer ' + backend.jwt] * 2
