"""Keys matchers module."""
from splitio.models.grammar.matchers.base import Matcher
from splitio.models.impressions import Label


class AllKeysMatcher(Matcher):
    """A matcher that always returns True."""

    def _build(self, raw_matcher):
        """
        Build an AllKeysMatcher.

        :param raw_matcher: raw matcher as fetched from splitChanges response.
        :type raw_matcher: dict
        """
        pass

    def _match(self, key, attributes=None, context=None):
        """
        Evaluate user input against a matcher and return whether the match is successful.

        :param key: User key.
        :type key: str.
        :param attributes: Custom user attributes.
        :type attributes: dict.
        :param context: Evaluation context
        :type context: dict

        :returns: Wheter the match is successful.
        :rtype: bool
        """
        return key is not None

    def __str__(self):
        """Return string Representation."""
        return 'in segment all'

    def _add_matcher_specific_properties_to_json(self):
        """Add matcher specific properties to base dict before returning it."""
        return {}


class UserDefinedSegmentMatcher(Matcher):
    """Matcher that returns true when the submitted key belongs to a segment."""

    def _build(self, raw_matcher):
        """
        Build an UserDefinedSegmentMatcher.

        :param raw_matcher: raw matcher as fetched from splitChanges response.
        :type raw_matcher: dict
        """
        self._segment_name = raw_matcher['userDefinedSegmentMatcherData']['segmentName']

    def _match(self, key, attributes=None, context=None):
        """
        Evaluate user input against a matcher and return whether the match is successful.

        :param key: User key.
        :type key: str.
        :param attributes: Custom user attributes.
        :type attributes: dict.
        :param context: Evaluation context
        :type context: dict

        :returns: Wheter the match is successful.
        :rtype: bool
        """
        matching_data = self._get_matcher_input(key, attributes)
        if matching_data is None:
            return False

        return context['ec'].segment_memberships[self._segment_name]

    def _add_matcher_specific_properties_to_json(self):
        """Return UserDefinedSegment specific properties."""
        return {
            'userDefinedSegmentMatcherData': {
                'segmentName': self._segment_name
            }
        }

    def __str__(self):
        """Return string Representation."""
        return 'in segment {segment_name}'.format(
            segment_name=self._segment_name
        )


class LargeSegmentUnavailable(Exception):
    """A large segment matcher can't answer: the evaluation becomes ``control`` with ``label`` (SDK spec sec. 10)."""

    def __init__(self, label):
        super(LargeSegmentUnavailable, self).__init__(label)
        self.label = label


class LargeSegmentMatcher(Matcher):
    """Matcher that returns true when the submitted key belongs to a large segment."""

    def _build(self, raw_matcher):
        self.large_segment_name = raw_matcher['userDefinedLargeSegmentMatcherData']['largeSegmentName']

    def _match(self, key, attributes=None, context=None):
        from splitio.large_segments.types import Membership
        matching_data = self._get_matcher_input(key, attributes)
        if matching_data is None:
            return False
        storage = context['ec'].large_segments
        if storage is None:
            raise LargeSegmentUnavailable(Label.LS_ENGINE_MISSING)
        result = storage.contains(self.large_segment_name, str(matching_data))
        if result is Membership.IN:
            return True
        if result is Membership.NOT_IN:
            return False
        raise LargeSegmentUnavailable({Membership.ENGINE_MISSING: Label.LS_ENGINE_MISSING,
                                       Membership.CAPACITY_EXCEEDED: Label.LS_CAPACITY_EXCEEDED}
                                      .get(result, Label.LS_NOT_READY))

    def __str__(self):
        return 'in large segment %s' % self.large_segment_name

    def _add_matcher_specific_properties_to_json(self):
        return {'userDefinedLargeSegmentMatcherData': {'largeSegmentName': self.large_segment_name}}
