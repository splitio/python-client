"""Pure parts of the token source: the grant, the error type and the expiry rules. No I/O, no locks."""
import collections

REFRESH_MARGIN = 60  # seconds before ``exp`` at which a grant is considered stale

# ``response`` is the parsed v3/auth answer (a ``splitio.models.token.Token``); consumers read channels and the
# streaming flags from it, the source itself only looks at the expiry.
Grant = collections.namedtuple('Grant', ['jwt', 'expires_at', 'response'])


class AuthError(Exception):
    """No usable token could be obtained. ``retryable`` says whether trying again later can help."""

    def __init__(self, reason, status=None, retryable=True):
        super(AuthError, self).__init__(reason)
        self.reason = reason
        self.status = status
        self.retryable = retryable


def retryable_status(status):
    """Network failures (no status), 5xx, 408 and 429 are worth retrying; other 4xx are not."""
    return status is None or status < 400 or status >= 500 or status in (408, 429)


def needs_refresh(grant, now, margin=REFRESH_MARGIN):
    """True when there is no grant or it expires within ``margin`` seconds."""
    return grant is None or now >= grant.expires_at - margin


def supersedes(candidate, cached):
    """A cached grant is only replaced by one that doesn't expire earlier (monotonic)."""
    return cached is None or candidate.expires_at >= cached.expires_at
