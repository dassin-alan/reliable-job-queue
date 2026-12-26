"""Time handling.

All timestamps are stored in UTC with an explicit offset, formatted as
ISO-8601 with microsecond precision. Because every stored value uses the exact
same format (fixed width, same timezone suffix), lexicographic string
comparison is equivalent to chronological ordering, which is what the SQL
``<=`` / ``>`` predicates rely on.

``Clock`` is injectable so tests can control time deterministically without
real ``sleep()`` calls (see ``tests/support.py`` ``FakeClock``).
"""

import datetime

UTC = datetime.timezone.utc


class Clock:
    """Injectable clock. Default implementation returns real UTC time."""

    def now(self):
        return datetime.datetime.now(UTC)

    def now_iso(self):
        return self.format(self.now())

    @staticmethod
    def format(dt):
        if dt is None:
            return None
        return dt.astimezone(UTC).isoformat(timespec="microseconds")

    @staticmethod
    def parse(value):
        if value is None:
            return None
        return datetime.datetime.fromisoformat(value)

    @staticmethod
    def normalize(dt):
        if dt.tzinfo is None:
            return dt.replace(tzinfo=UTC)
        return dt.astimezone(UTC)
