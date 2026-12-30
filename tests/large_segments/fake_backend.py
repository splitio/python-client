"""Tiny in-process fake of /v3/auth, the v2 RFD and content URLs, for large segment tests."""
import base64
import hashlib
import json
import threading
import time
from http.server import BaseHTTPRequestHandler, HTTPServer


def fake_jwt(env_id='env-1', ttl=3600):
    def b64(obj):
        return base64.urlsafe_b64encode(json.dumps(obj).encode()).decode().rstrip('=')
    return '.'.join([b64({'alg': 'none'}), b64({'exp': int(time.time()) + ttl, 'x-fme-envId': env_id}), 'sig'])


def sha(data):
    return base64.b64encode(hashlib.sha256(data).digest()).decode()


class FakeBackend(object):
    """``segments[name] = {'cn': int, 'keys': [str], 'deltas': [(sc, tc, [lines])]}``; ``empty`` = names serving LS_EMPTY."""

    def __init__(self):
        self.segments = {}
        self.empty = set()
        self.files = {}
        self.requests = []
        self.corrupt_paths = set()
        self.bad_auth_once = False
        self.presigned = False     # emit escape-hatch URLs (no placeholder, self-authorizing) instead of templates
        self.prefix = ''           # path prefix the backend serves under (the SDK URL override), e.g. '/api'
        self.content_auth = []     # Authorization header seen on each content request, in order
        self.jwt = fake_jwt()
        backend = self

        class Handler(BaseHTTPRequestHandler):
            def log_message(self, *args):
                pass

            def do_GET(self):  # pylint: disable=invalid-name
                backend.requests.append(self.path)
                path, _, query = self.path.partition('?')
                if path.startswith('/presigned/'):
                    backend.content_auth.append(self.headers.get('Authorization'))
                    if 'sig=ok' not in query or self.headers.get('Authorization'):
                        return self._send(403, b'')
                    return self._send(200, backend.files.get(path[len('/presigned'):], b''))
                if backend.prefix and path != '/v3/auth':   # auth has its own URL
                    if not path.startswith(backend.prefix + '/'):
                        return self._send(404, b'')
                    path = path[len(backend.prefix):]
                if path.startswith('/files/'):
                    backend.content_auth.append(self.headers.get('Authorization'))
                if path == '/v3/auth':
                    return self._send(200, json.dumps({'token': backend.jwt}).encode())
                if self.headers.get('Authorization') != 'Bearer ' + backend.jwt or backend.bad_auth_once:
                    backend.bad_auth_once = False
                    return self._send(401, b'')
                if path.startswith('/v2/largeSegmentRFD/'):
                    return self._rfd(path.rsplit('/', 1)[1], query)
                if path in backend.files:
                    return self._send(200, backend.files[path])
                return self._send(404, b'')

            def _rfd(self, name, query):
                seg = backend.segments.get(name)
                if seg is None and name not in backend.empty:
                    return self._send(404, b'')
                since = dict(p.split('=') for p in query.split('&') if p).get('since')
                cn = seg['cn'] if seg else 1
                if since is not None and int(since) == cn:
                    return self._send(304, b'')
                base = '{{SDK_URL}}' if not backend.presigned else 'http://127.0.0.1:%d/presigned' % backend.port
                suffix = '' if not backend.presigned else '?sig=ok'
                if seg is None:
                    dto = {'n': name, 't': 'LS_EMPTY', 'v': '2.0', 'cn': cn}
                    return self._send(200, json.dumps(dto).encode())
                body = ''.join(k + '\n' for k in sorted(seg['keys'], key=lambda s: s.encode())).encode()
                snap_path = '/files/%s-%d.txt' % (name, cn)
                backend.files[snap_path] = body
                dto = {'n': name, 't': 'LS_NEW_DEFINITION', 'v': '2.0', 'cn': cn, 'i': 0,
                       'sn': {'u': base + snap_path + suffix, 'f': 1, 'c': 0, 's': len(body), 'h': sha(body),
                              'k': len(seg['keys'])},
                       'dl': []}
                for sc, tc, lines in seg.get('deltas', []):
                    if since is not None and sc < int(since):
                        continue
                    data = ''.join(l + '\n' for l in lines).encode()
                    dpath = '/files/%s-%d-%d.delta' % (name, sc, tc)
                    backend.files[dpath] = data
                    dto['dl'].append({'u': base + dpath + suffix, 'f': 2, 'c': 0, 's': len(data), 'h': sha(data),
                                      'sc': sc, 'tc': tc})
                for p in backend.corrupt_paths:
                    if p in backend.files:
                        backend.files[p] = backend.files[p][:-1] + b'X'
                self._send(200, json.dumps(dto).encode())

            def _send(self, status, body):
                self.send_response(status)
                self.send_header('Content-Length', str(len(body)))
                self.end_headers()
                self.wfile.write(body)

        self._server = HTTPServer(('127.0.0.1', 0), Handler)
        self.port = self._server.server_address[1]
        self.url = 'http://127.0.0.1:%d' % self.port
        self._thread = threading.Thread(target=self._server.serve_forever, daemon=True)
        self._thread.start()

    def close(self):
        self._server.shutdown()
        self._server.server_close()


def shared_tokens(http_client):
    """What the factory hands the manager: a TokenSource over the backend's v3/auth."""
    from splitio.api.auth import AuthAPI, server_side_capabilities
    from splitio.auth import TokenSource
    from splitio.client.util import SdkMetadata
    from splitio.large_segments.quiet import NoTelemetry
    api = AuthAPI(http_client, 'sdk-key', SdkMetadata('1.0', 'host', '1.2.3.4'), NoTelemetry(),
                  server_side_capabilities(large_segments=True))
    return TokenSource(api)
