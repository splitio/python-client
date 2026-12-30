"""LS_DEFINITION_UPDATE_V2 handling (SDK spec sec. 7.6): parser and processor (sync and async) hand-off."""
import asyncio
import json

import pytest

from splitio.push.manager import PushManager
from splitio.push.parser import EventParsingException, LargeSegmentUpdate, UpdateType, parse_incoming_event
from splitio.push.processor import MessageProcessor, MessageProcessorAsync
from splitio.push.sse import SSEEvent
from splitio.sync.synchronizer import Synchronizer


# ---- parser ------------------------------------------------------------------------------------------------------

def _message(payload):
    return SSEEvent('1', 'message', None, json.dumps({
        'id': 'x', 'timestamp': 1, 'channel': 'org_env_ls', 'data': json.dumps(payload)}))


def test_parser_returns_the_entries_untouched():
    entries = [{'n': 'ls', 'cn': 5}]
    parsed = parse_incoming_event(_message({'type': 'LS_DEFINITION_UPDATE_V2', 'cn': 5, 'ls': entries}))
    assert isinstance(parsed, LargeSegmentUpdate)
    assert (parsed.update_type, parsed.change_number, parsed.entries) == (UpdateType.LS_DEFINITION_UPDATE_V2, 5, entries)
    assert 'ls' in str(parsed)


@pytest.mark.parametrize('ls', [None, 'nope', {'n': 'ls'}])
def test_parser_marks_a_missing_or_malformed_ls_list_as_no_entries(ls):
    payload = {'type': 'LS_DEFINITION_UPDATE_V2', 'cn': 5}
    if ls is not None:
        payload['ls'] = ls
    parsed = parse_incoming_event(_message(payload))
    assert parsed.entries is None
    assert str(parsed).endswith('segments=[]')


def test_parser_still_rejects_unknown_types():
    with pytest.raises(EventParsingException):
        parse_incoming_event(_message({'type': 'SOMETHING_ELSE'}))


# ---- push manager / processor / synchronizer --------------------------------------------------------------------

def test_unparseable_event_does_not_crash_the_event_handler(mocker):
    """The error branch used to read ``event.event_type`` (not an SSEEvent field) and killed the connection."""
    manager = PushManager(mocker.Mock(), mocker.Mock(), mocker.Mock(), mocker.Mock(), mocker.Mock())
    manager._event_handler(_message({'type': 'SOMETHING_ELSE'}))      # must not raise
    manager._event_handler(SSEEvent('1', 'message', None, 'not json'))


def test_processor_hands_the_notification_to_the_synchronizer(mocker):
    sync = mocker.Mock(spec=Synchronizer)
    processor = MessageProcessor(sync, mocker.Mock())
    update = LargeSegmentUpdate('c', 1, 5, [{'n': 'ls'}])
    processor.handle(update)
    sync.handle_large_segment_update.assert_called_once_with(update)


def test_async_processor_hands_the_notification_to_the_synchronizer(mocker):
    sync = mocker.Mock(spec=Synchronizer)
    processor = MessageProcessorAsync(sync, mocker.Mock())
    update = LargeSegmentUpdate('c', 1, 5, [{'n': 'ls'}])
    asyncio.run(processor.handle(update))
    sync.handle_large_segment_update.assert_called_once_with(update)
