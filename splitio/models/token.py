"""Token module"""

import base64
import json


class Token(object):
    """Token object class."""

    def __init__(self, push_enabled, token, channels, exp, iat, env_id=None):
        """
        Class constructor.

        :param push_enabled: flag push enabled.
        :type push_enabled: bool

        :param token: Token from auth.
        :type token: str

        :param channels: Channels parsed from token.
        :type channels: str

        :param exp: exp parsed from token.
        :type exp: int

        :param iat: iat parsed from token.
        :type iat: int

        :param env_id: environment id (``x-fme-envId`` claim).
        :type env_id: str
        """
        self._env_id = env_id
        self._push_enabled = push_enabled
        self._token = token
        self._channels = channels
        self._exp = exp
        self._iat = iat

    @property
    def push_enabled(self):
        """Return push_enabled"""
        return self._push_enabled

    @property
    def token(self):
        """Return token"""
        return self._token

    @property
    def channels(self):
        """Return channels"""
        return self._channels

    @property
    def exp(self):
        """Return exp"""
        return self._exp

    @property
    def env_id(self):
        """Return the environment id the token belongs to"""
        return self._env_id

    @property
    def iat(self):
        """Return iat"""
        return self._iat


def _decode_claims(jwt):
    """Decode a JWT payload (base64url). The signature is not verified: the SDK only reads its claims."""
    parts = jwt.strip().split('.')
    if len(parts) < 2:
        raise ValueError('malformed JWT')
    payload = parts[1]
    try:
        return json.loads(base64.urlsafe_b64decode(payload + '=' * (-len(payload) % 4)))
    except (TypeError, ValueError) as exc:  # binascii.Error and JSONDecodeError are ValueErrors
        raise ValueError('malformed JWT payload') from exc


def from_raw_v3(raw_token):
    """
    Parse a ``v3/auth`` response: ``{"token": <jwt>, "config": {"streaming": {"enabled": bool, "delay": int}}}``.

    The JWT and its expiry are kept even when streaming is disabled: they are also the Bearer credential for
    the large segments endpoints. Streaming counts as enabled only when the backend enables it and the token
    grants channels (``x-ably-capability``).

    :param raw_token: decoded ``v3/auth`` response body.
    :type raw_token: dict

    :raises ValueError: when the body has no JWT, or the JWT is malformed.

    :return: New token model object
    :rtype: splitio.models.token.Token
    """
    if not isinstance(raw_token, dict) or not raw_token.get('token'):
        raise ValueError('auth response has no token')

    jwt = raw_token['token']
    claims = _decode_claims(jwt)
    streaming = (raw_token.get('config') or {}).get('streaming') or {}
    capability = claims.get('x-ably-capability')
    push_enabled = bool(streaming.get('enabled')) and bool(capability)
    channels = json.loads(capability) if push_enabled else None
    return Token(push_enabled, jwt, channels, claims.get('exp'), claims.get('iat'), claims.get('x-fme-envId'))
