from datetime import datetime, timedelta
from typing import Any

from saltbox_core.monitoring.periods import utc

PING_TIMEOUT = 5
# Allow two scheduler ticks for dispatch, while retaining the original due time as the gap boundary.
DISPATCH = timedelta(seconds=2)
LEASE = timedelta(seconds=PING_TIMEOUT + 3)


def missed_at(row: dict[str, Any], now: datetime) -> datetime | None:
    start = row.get('ping_started')
    if start:
        return utc(start) if utc(start) + LEASE <= now else None
    due = row.get('ping_retry') or row.get('ping_due')
    return utc(due) if due and utc(due) + DISPATCH < now else None
