"""Key rules shared by the in-memory storage and the delta parser (protocol spec sec. 9)."""

MAX_KEY_BYTES = 250


class InvalidKey(ValueError):
    """A key broke a rule: empty, too long, ``\\r``, bad UTF-8 or out of order."""


def check_key(key):
    """Validate one ``bytes`` key (1-250 bytes, valid UTF-8, no CR / LF)."""
    n = len(key)
    if n == 0:
        raise InvalidKey('empty key')
    if n > MAX_KEY_BYTES:
        raise InvalidKey('key longer than %d bytes' % MAX_KEY_BYTES)
    if b'\r' in key or b'\n' in key:
        raise InvalidKey('key contains a line terminator')
    try:
        key.decode('utf-8')
    except UnicodeDecodeError as exc:
        raise InvalidKey('key is not valid UTF-8') from exc


def strictly_increasing(lines):
    """Yield validated keys, requiring strictly increasing unsigned byte order (this also rules out duplicates)."""
    previous = None
    for key in lines:
        check_key(key)
        if previous is not None and key <= previous:
            raise InvalidKey('keys are not strictly increasing')
        previous = key
        yield key


def parse_delta(ops):
    """Yield ``(op, key)`` from delta lines (``+key`` / ``-key``), checking order on the key part."""
    previous = None
    for line in ops:
        if not line or line[0:1] not in (b'+', b'-'):
            raise InvalidKey('delta line must start with + or -')
        key = line[1:]
        check_key(key)
        if previous is not None and key <= previous:
            raise InvalidKey('delta keys are not strictly increasing')
        previous = key
        yield line[0:1].decode('ascii'), key
