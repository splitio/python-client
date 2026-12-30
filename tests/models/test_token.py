"""Token model tests module."""
import base64
import json

import pytest

from splitio.models import token


def _jwt(claims):
    """Unsigned JWT with the given claims (base64url, no padding), as the auth service issues them."""
    def enc(obj):
        return base64.urlsafe_b64encode(json.dumps(obj).encode()).decode().rstrip('=')
    return '%s.%s.signature' % (enc({'alg': 'HS256', 'typ': 'JWT'}), enc(claims))


CHANNELS = {
    'NzM2MDI5Mzc0_MTgyNTg1MTgwNg==_control': ['subscribe'],
    'NzM2MDI5Mzc0_MTgyNTg1MTgwNg==_rules': ['subscribe'],
    'NzM2MDI5Mzc0_MTgyNTg1MTgwNg==_segments': ['subscribe'],
    'NzM2MDI5Mzc0_MTgyNTg1MTgwNg==_ls': ['subscribe'],
    'control_pri': ['subscribe', 'channel-metadata:publishers'],
    'control_sec': ['subscribe', 'channel-metadata:publishers'],
}
CLAIMS = {'exp': 1602088127, 'iat': 1602084527, 'x-fme-envId': 'env', 'x-ably-capability': json.dumps(CHANNELS)}


class TokenTests(object):
    """v3 auth response parsing."""

    def test_streaming_enabled(self):
        jwt = _jwt(CLAIMS)
        parsed = token.from_raw_v3({'token': jwt, 'config': {'streaming': {'enabled': True, 'delay': 60}}})
        assert isinstance(parsed, token.Token)
        assert parsed.push_enabled is True
        assert parsed.token == jwt
        assert parsed.iat == 1602084527
        assert parsed.exp == 1602088127
        assert parsed.channels == CHANNELS

    def test_streaming_disabled_keeps_the_jwt(self):
        """The JWT is also the large segments credential, so it survives a disabled stream."""
        jwt = _jwt(CLAIMS)
        parsed = token.from_raw_v3({'token': jwt, 'config': {'streaming': {'enabled': False, 'delay': 0}}})
        assert parsed.push_enabled is False
        assert parsed.channels is None
        assert parsed.token == jwt
        assert parsed.exp == 1602088127

    def test_no_streaming_config_means_disabled(self):
        parsed = token.from_raw_v3({'token': _jwt(CLAIMS)})
        assert parsed.push_enabled is False
        assert parsed.channels is None

    def test_enabled_without_channels_means_disabled(self):
        claims = dict(CLAIMS)
        del claims['x-ably-capability']
        parsed = token.from_raw_v3({'token': _jwt(claims), 'config': {'streaming': {'enabled': True}}})
        assert parsed.push_enabled is False
        assert parsed.channels is None
        assert parsed.exp == 1602088127

    @pytest.mark.parametrize('raw', [{}, {'token': ''}, {'token': None}, None, []])
    def test_missing_token_is_an_error(self, raw):
        with pytest.raises(ValueError, match='no token'):
            token.from_raw_v3(raw)

    @pytest.mark.parametrize('jwt', ['no-dots', 'a.!!!notbase64!!!.c', 'a.%s.c' % base64.urlsafe_b64encode(b'not json').decode()])
    def test_malformed_jwt_is_an_error(self, jwt):
        with pytest.raises(ValueError, match='malformed JWT'):
            token.from_raw_v3({'token': jwt, 'config': {'streaming': {'enabled': True}}})
