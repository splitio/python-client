"""Gzip (c=1) handling in the content fetcher."""
import gzip

import pytest

from splitio.large_segments.fetcher import Downloaded, FetchError, FileObject, LargeSegmentFetcher


def _file(tmp_path, data):
    path = tmp_path / ('f%d.dl' % len(list(tmp_path.iterdir())))
    path.write_bytes(data)
    return str(path)


def _fo(c, h='x'):
    return FileObject({'u': 'http://x', 'f': 1, 'c': c, 'h': h})


def test_gzip_lines_roundtrip(tmp_path):
    path = _file(tmp_path, gzip.compress(b'a\nb\nc'))
    assert list(Downloaded(path, 1, 1).lines()) == [b'a', b'b', b'c']


def test_damaged_gzip_is_format_mismatch(tmp_path):
    path = _file(tmp_path, gzip.compress(b'a\nb\n' * 1000)[:-20])
    with pytest.raises(FetchError) as exc:
        list(Downloaded(path, 1, 1).lines())
    assert exc.value.reason == 'format_mismatch'


def test_magic_must_match_c(tmp_path):
    gz, plain = _file(tmp_path, gzip.compress(b'a\n')), _file(tmp_path, b'a\n')
    LargeSegmentFetcher._check_magic(_fo(1), gz)
    LargeSegmentFetcher._check_magic(_fo(0), plain)
    for fo, path in ((_fo(1), plain), (_fo(0), gz)):
        with pytest.raises(FetchError) as exc:
            LargeSegmentFetcher._check_magic(fo, path)
        assert exc.value.reason == 'format_mismatch'


def test_pre_rollout_skips_sniff(tmp_path):
    LargeSegmentFetcher._check_magic(_fo(0, h=None), _file(tmp_path, gzip.compress(b'a\n')))
