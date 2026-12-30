"""HTTP client helpers shared by the large segments fetch path."""
import copy


class NoTelemetry(object):
    """Sink for the HTTP client's per-request telemetry (large segments report their own metrics, sec. 13)."""

    def __getattr__(self, name):
        return lambda *args, **kwargs: None


def quiet_client(http_client):
    """A copy of ``http_client`` that doesn't record into the SDK's shared per-resource telemetry."""
    clone = copy.copy(http_client)
    clone.set_telemetry_data('large_segment', NoTelemetry())
    return clone
